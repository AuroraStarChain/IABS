#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TOOL_NeuroSymbolic.py

Módulo de Raciocínio Neuro-Simbólico para IABS Multitenant SaaS
Integração entre:
 - TOOL_Corpus.py (camada neural: embeddings BERTimbau, Bedrock)
 - TOOL_Neptune_Query.py (camada simbólica: grafo Neptune)
 - IABS_LEX (camada aplicacional: geração e interface)

Funcionalidades principais:
 - fuse_context(tenant_id, case_id, document_id): obtém contexto neural + simbólico
 - infer_case_suggestion(...): produz sugestão híbrida (texto + explicações)
 - explain_inference(result): gera explicação estruturada das evidências
 - api endpoints (FastAPI) para integração com HITL / LEX

Modo SIMULATE disponível para execução local sem AWS.

Requisitos (opcionais): boto3, TOOL_Corpus, TOOL_Neptune_Query
"""
from __future__ import annotations
import os
import json
import logging
import uuid
from typing import Dict, Any, List, Optional
from datetime import datetime

# Tentativa de importar módulos parceiros; se não existirem, roda em SIMULATE
try:
    from TOOL_Corpus import embed_with_bertimbau, index_document_with_embeddings  # type: ignore
except Exception:
    embed_with_bertimbau = lambda text: []
    index_document_with_embeddings = lambda doc_id, text, metadata=None: {"doc_id": doc_id}

try:
    import TOOL_Neptune_Query as neptune  # type: ignore
except Exception:
    neptune = None

# Bedrock/runtime clients (opcionais)
try:
    import boto3
except Exception:
    boto3 = None

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

# Config
SIMULATE = os.getenv("SIMULATE", "1") == "1"
AWS_REGION = os.getenv("AWS_REGION", "sa-east-1")
BEDROCK_MODEL_ID = os.getenv("BEDROCK_MODEL_ID", "anthropic.claude-3-haiku-20240307-v1:0")
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")

logging.basicConfig()
logger = logging.getLogger("TOOL_NeuroSymbolic")
logger.setLevel(LOG_LEVEL)

# FastAPI app
app = FastAPI(title="TOOL_NeuroSymbolic", version="0.1")

# ----------------- Models -----------------
class SuggestRequest(BaseModel):
    tenant_id: str
    case_id: str
    document_id: Optional[str] = None
    context: Optional[str] = None
    domain: Optional[str] = Field(default="judicial", description="judicial | administrativo | tributario")

class SuggestResponse(BaseModel):
    request_id: str
    tenant_id: str
    case_id: str
    suggestion_text: str
    explanation: Dict[str, Any]
    evidences: List[Dict[str, Any]]
    timestamp: str

# ----------------- Helpers -----------------

def _now_iso() -> str:
    return datetime.utcnow().isoformat()

def _generate_id() -> str:
    return str(uuid.uuid4())

# Bedrock generation (wrapper)
def generate_text_with_bedrock(prompt: str, max_tokens: int = 512) -> str:
    """Gera texto via Bedrock/Claude; em SIMULATE retorna versão sintetizada."""
    logger.debug("generate_text_with_bedrock prompt=%s", prompt[:200])
    if SIMULATE or boto3 is None:
        # Resposta simulada curta
        return f"[SIMULATED SUGGESTION] {prompt[:240]}"
    try:
        br = boto3.client("bedrock-runtime", region_name=AWS_REGION)
        body = {"messages": [{"role": "user", "content": [{"type": "text", "text": prompt}]}], "max_tokens": max_tokens}
        resp = br.invoke_model(modelId=BEDROCK_MODEL_ID, body=json.dumps(body))
        payload = json.loads(resp["body"].read().decode("utf-8"))
        # heuristic return
        return payload.get("output_text") or json.dumps(payload)
    except Exception as e:
        logger.exception("Bedrock generation failed: %s", e)
        return f"[ERROR_GENERATION] {str(e)}"

# Fuse context: neural + symbolic
def fuse_context(tenant_id: str, case_id: str, document_id: Optional[str] = None, context_text: Optional[str] = None) -> Dict[str, Any]:
    """Combina contexto neural (embeddings, documentos similares) com contexto simbólico (subgrafo)."""
    logger.info("Fusing context tenant=%s case=%s doc=%s", tenant_id, case_id, document_id)
    fused: Dict[str, Any] = {"tenant_id": tenant_id, "case_id": case_id, "timestamp": _now_iso()}

    # 1) simbólico: extrair subgrafo do Neptune
    try:
        if neptune is not None:
            subg = neptune.export_subgraph_for_case(tenant_id, case_id)
        else:
            subg = {"status": "simulate", "case": case_id, "vertices": [], "edges": []}
    except Exception as e:
        logger.exception("Erro exportando subgrafo: %s", e)
        subg = {"status": "error", "error": str(e)}
    fused["symbolic"] = subg

    # 2) neural: obter embeddings e docs similares
    try:
        # se documento informado, tenta similaridade por doc
        if document_id and neptune is not None:
            similar = neptune.query_similar_documents_by_doc(tenant_id, document_id, top_k=5)
        else:
            similar = []
    except Exception as e:
        logger.exception("Erro computing similarity: %s", e)
        similar = []
    fused["neural"] = {"similar_documents": similar}

    # 3) optionally enrich with context_text embedding
    if context_text:
        try:
            emb = embed_with_bertimbau(context_text)
            fused["neural"]["context_embedding_size"] = len(emb) if emb else 0
        except Exception as e:
            logger.exception("Erro embed context_text: %s", e)

    return fused

# Explain inference: constrói justificativa humana-legível
def explain_inference(fused_context: Dict[str, Any], decision_hint: Optional[str] = None) -> Dict[str, Any]:
    """Gera explicação estruturada baseada no subgrafo e nas evidências neurais."""
    explanation = {"why": [], "evidence": []}
    # exemplo simples: extrair nós mais relevantes
    try:
        sym = fused_context.get("symbolic", {})
        neural = fused_context.get("neural", {})
        # se houver vertices, escolhe alguns para justificar
        vertices = sym.get("vertices") if isinstance(sym, dict) else []
        if vertices:
            top = vertices[:3]
            for v in top:
                explanation["why"].append(f"Vértice relevante: {v.get('entityId')} (label={v.get('label')})")
                explanation["evidence"].append({"entity": v.get("entityId"), "properties": v.get("properties")})
        # inclui similar docs
        for s in neural.get("similar_documents", []):
            explanation["why"].append(f"Documento similar: {s.get('entity')} (score={s.get('score')})")
            explanation["evidence"].append({"similar_doc": s})
        if decision_hint:
            explanation["why"].append(f"Sugestão baseada em hint: {decision_hint}")
    except Exception as e:
        logger.exception("Erro building explanation: %s", e)
        explanation["error"] = str(e)
    return explanation

# Infer case suggestion: gera sugestão textual com justificativa
def infer_case_suggestion(tenant_id: str, case_id: str, document_id: Optional[str] = None, context_text: Optional[str] = None, domain: str = "judicial") -> Dict[str, Any]:
    """Orquestra a fusão de contexto e gera sugestão textual + explicação."""
    req_id = _generate_id()
    fused = fuse_context(tenant_id, case_id, document_id, context_text)
    explanation = explain_inference(fused)

    # compõe prompt para Bedrock (neuro part)
    prompt_parts = [f"Contexto simbólico (resumo): {len(fused.get('symbolic', {}).get('vertices', []))} nós;",
                    f"Documentos semelhantes: {len(fused.get('neural', {}).get('similar_documents', []))};",
                    f"Contexto texto (curto): {context_text[:400] if context_text else 'N/A'}"]
    if domain:
        prompt_parts.append(f"Dominio: {domain}")
    prompt = "\n".join(prompt_parts) + "\n\nGere uma sugestão de sentença/parecer resumida e em linguagem formal, incluindo uma justificativa em 3 pontos."  # noqa: E501

    suggestion_text = generate_text_with_bedrock(prompt)

    # montar evidências (compact)
    evidences = []
    for ev in fused.get("neural", {}).get("similar_documents", []):
        evidences.append({"type": "similar_doc", "entity": ev.get("entity"), "score": ev.get("score"), "metadata": ev.get("metadata")})
    # incluir primeiros vértices do grafo como evidência
    sym_verts = fused.get("symbolic", {}).get("vertices", []) or []
    for v in sym_verts[:3]:
        evidences.append({"type": "graph_node", "entity": v.get("entityId"), "label": v.get("label"), "properties": v.get("properties")})

    result = {
        "request_id": req_id,
        "tenant_id": tenant_id,
        "case_id": case_id,
        "suggestion_text": suggestion_text,
        "explanation": explanation,
        "evidences": evidences,
        "timestamp": _now_iso()
    }

    # opcional: gravar rastro (S3 / DynamoDB) - aqui apenas log
    logger.info("Inferência realizada request_id=%s tenant=%s case=%s", req_id, tenant_id, case_id)
    return result

# ----------------- FastAPI Endpoints -----------------
@app.post("/tenants/{tenant_id}/cases/{case_id}/suggest", response_model=SuggestResponse)
def endpoint_suggest(tenant_id: str, case_id: str, payload: SuggestRequest):
    """Endpoint HTTP para solicitar sugestão neuro-simbólica para um caso específico."""
    if payload.tenant_id != tenant_id or payload.case_id != case_id:
        raise HTTPException(status_code=400, detail="TenantID/CaseID mismatch between path and payload")
    try:
        res = infer_case_suggestion(tenant_id, case_id, payload.document_id, payload.context, payload.domain)
        return SuggestResponse(request_id=res["request_id"], tenant_id=res["tenant_id"], case_id=res["case_id"], suggestion_text=res["suggestion_text"], explanation=res["explanation"], evidences=res["evidences"], timestamp=res["timestamp"])  # noqa: E501
    except Exception as e:
        logger.exception("Erro endpoint_suggest: %s", e)
        raise HTTPException(status_code=500, detail=str(e))

# ----------------- CLI / Teste Local -----------------
if __name__ == "__main__":
    # Demonstração local (simulada)
    print("Executando demo neuro-simbólica em modo SIMULATE=%s" % SIMULATE)
    demo = infer_case_suggestion("TJ-SP", "JUD-2025-0001", document_id="DOC-8899", context_text="Pedido de tutela antecipada por danos morais", domain="judicial")
    print(json.dumps(demo, indent=2, ensure_ascii=False))
    # Administrativo
    demo2 = infer_case_suggestion("MP-SP", "ADM-2025-1234", context_text="Análise de conformidade regulatória", domain="administrativo")
    print(json.dumps(demo2, indent=2, ensure_ascii=False))              
    # Tributário
    demo3 = infer_case_suggestion("RF-BR", "TRB-2025-5678", document_id="DOC-4321", domain="tributario")
    print(json.dumps(demo3, indent=2, ensure_ascii=False))      
# ============================
