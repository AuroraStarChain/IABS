"""
IABS SaaS  Human-in-the-Loop (A2I) + Bedrock + Integrações Externas
Arquitetura multi-tenant com endpoints por TenantID, CaseID e DocumentID.

Este exemplo usa FastAPI e simula integrações AWS (A2I, Bedrock, S3, DynamoDB, Step Functions)
quando a variável de ambiente SIMULATE=1. Caso contrário, tenta usar boto3.

Como executar localmente:
    pip install fastapi uvicorn pydantic boto3 botocore
    SIMULATE=1 uvicorn app:app --reload --port 8000

Endpoints principais:
    POST /tenants/{tenant_id}/cases/{case_id}/documents/{document_id}/process
        - Inicia o fluxo para um tipo de processo (ex.: "RecursoApelacao", "PeticaoInicial", etc.)
    POST /tenants/{tenant_id}/human-loop/{task_id}/callback
        - Callback de revisão humana (A2I) com as correções e o responsável
    POST /simulate/error
        - Dispara um fluxo com confiança baixa para testar a intervenção humana

Observação: Este código é um blueprint didático altamente comentado.
"""

# =========================
# Imports
# =========================
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
from typing import Optional, Dict, Any, List
import os
import json
import time
import uuid

# Tente importar boto3; se não for possível, continue em modo SIMULATE
try:
    import boto3  # type: ignore
except Exception:
    boto3 = None

# =========================
# Configurações e Flags
# =========================
SIMULATE = os.getenv("SIMULATE", "1") == "1"
AWS_REGION = os.getenv("AWS_REGION", "us-east-1")
S3_BUCKET = os.getenv("S3_BUCKET", "iabs-saas-docs-simulated")
DDB_AUDIT_TABLE = os.getenv("DDB_AUDIT_TABLE", "IABS_Audit")
DDB_DOC_TABLE = os.getenv("DDB_DOC_TABLE", "IABS_Documents")
DDB_CASE_TABLE = os.getenv("DDB_CASE_TABLE", "IABS_Cases")
A2I_FLOW_ARN = os.getenv("A2I_FLOW_ARN", "arn:aws:sagemaker:us-east-1:123456789012:flow-definition/iabs-hitl")
BEDROCK_MODEL_ID = os.getenv("BEDROCK_MODEL_ID", "anthropic.claude-3-haiku-20240307-v1:0")

# =========================
# Simulações in-memory (quando SIMULATE=1)
# =========================
INMEM_DOCS: Dict[str, Dict[str, Any]] = {}
INMEM_CASES: Dict[str, Dict[str, Any]] = {}
INMEM_AUDIT: List[Dict[str, Any]] = []
INMEM_HUMAN_TASKS: Dict[str, Dict[str, Any]] = {}

# =========================
# Modelos de Dados
# =========================
class ProcessRequest(BaseModel):
    # Tipo do processo (PeticaoInicial, SentencaPrimeiraInstancia, RecursoApelacao, EmbargosDeclaracao,
    # ExecucaoFiscal, AuditoriaExtratoBancario, PublicacaoPortaria, Licitacao, Parecer)
    process_type: str = Field(..., description="Tipo de processo a orquestrar")
    # Metadados adicionais enviados pelo cliente
    metadata: Optional[Dict[str, Any]] = Field(default_factory=dict)

class HumanCallback(BaseModel):
    # ID do responsável humano que realizou a revisão
    responsible_user: str
    # Correções aplicadas pela revisão humana
    corrections: Dict[str, Any]
    # Observações e justificativa
    notes: Optional[str] = None

# =========================
# Helpers – Chaves Compostas e Audit
# =========================

def build_keys(tenant_id: str, case_id: str, document_id: Optional[str] = None) -> str:
    """Monta uma chave única canônica para indexar objetos no armazenamento in-memory.
    Ex.: TENANT#t1|CASE#c1|DOC#d1
    """
    base = f"TENANT#{tenant_id}|CASE#{case_id}"
    if document_id:
        base += f"|DOC#{document_id}"
    return base


def write_audit(action: str, tenant_id: str, case_id: str, document_id: Optional[str],
                before: Optional[Dict[str, Any]], after: Optional[Dict[str, Any]],
                actor: str, extra: Optional[Dict[str, Any]] = None) -> None:
    """Persiste registro de auditoria (entrada/saída, alterações, responsável).
    No modo SIMULATE, salva em memória; caso contrário, tenta DynamoDB.
    """
    record = {
        "audit_id": str(uuid.uuid4()),
        "timestamp": int(time.time()),
        "tenant_id": tenant_id,
        "case_id": case_id,
        "document_id": document_id,
        "action": action,
        "actor": actor,
        "before": before,
        "after": after,
        "extra": extra or {},
    }
    if SIMULATE or boto3 is None:
        INMEM_AUDIT.append(record)
    else:
        ddb = boto3.resource("dynamodb", region_name=AWS_REGION)
        table = ddb.Table(DDB_AUDIT_TABLE)
        table.put_item(Item=record)

# =========================
# Helpers – S3/Dynamo/OpenSearch/Bedrock/A2I (simulados)
# =========================

def put_document_store(tenant_id: str, case_id: str, document_id: str, payload: Dict[str, Any]) -> None:
    """Armazena/atualiza documento no storage lógico (DynamoDB ou memória)."""
    key = build_keys(tenant_id, case_id, document_id)
    if SIMULATE or boto3 is None:
        INMEM_DOCS[key] = payload
    else:
        ddb = boto3.resource("dynamodb", region_name=AWS_REGION)
        table = ddb.Table(DDB_DOC_TABLE)
        item = {"pk": key, **payload}
        table.put_item(Item=item)


def get_document_store(tenant_id: str, case_id: str, document_id: str) -> Optional[Dict[str, Any]]:
    """Obtém um documento do storage lógico."""
    key = build_keys(tenant_id, case_id, document_id)
    if SIMULATE or boto3 is None:
        return INMEM_DOCS.get(key)
    else:
        ddb = boto3.resource("dynamodb", region_name=AWS_REGION)
        table = ddb.Table(DDB_DOC_TABLE)
        resp = table.get_item(Key={"pk": key})
        return resp.get("Item")


def put_case_store(tenant_id: str, case_id: str, payload: Dict[str, Any]) -> None:
    """Armazena/atualiza o caso no storage lógico."""
    key = build_keys(tenant_id, case_id)
    if SIMULATE or boto3 is None:
        INMEM_CASES[key] = payload
    else:
        ddb = boto3.resource("dynamodb", region_name=AWS_REGION)
        table = ddb.Table(DDB_CASE_TABLE)
        item = {"pk": key, **payload}
        table.put_item(Item=item)


def bedrock_classify(text: str) -> Dict[str, Any]:
    """Chama um LLM do Bedrock para classificar/conferir confiança do documento.
    No modo simulado, retorna baixa confiança para acionar A2I em /simulate/error.
    """
    if SIMULATE or boto3 is None:
        # Simulamos um resultado com confiança variável
        confidence = 0.42 if os.getenv("FORCE_LOW_CONF", "0") == "1" else 0.93
        return {"label": "RecursoApelacao", "confidence": confidence}
    else:
        br = boto3.client("bedrock-runtime", region_name=AWS_REGION)
        body = {
            "anthropic_version": "bedrock-2023-05-31",
            "max_tokens": 64,
            "messages": [
                {"role": "user", "content": [{"type": "text", "text": f"Classifique o tipo do documento e retorne um JSON com label e confidence. Texto: {text[:2000]}"}]}
            ]
        }
        resp = br.invoke_model(modelId=BEDROCK_MODEL_ID, body=json.dumps(body))
        payload = json.loads(resp["body"].read().decode("utf-8"))
        # Para simplificar, supomos que o modelo retorna um JSON no texto.
        # Em produção, parsear o texto gerado com validação robusta.
        return payload.get("result", {"label": "Desconhecido", "confidence": 0.5})


def start_a2i_human_loop(task_name: str, input_content: Dict[str, Any]) -> str:
    """Inicia um Human Loop (A2I). No modo simulado, cria tarefa em memória."""
    task_id = str(uuid.uuid4())
    if SIMULATE or boto3 is None:
        INMEM_HUMAN_TASKS[task_id] = {
            "task_name": task_name,
            "input": input_content,
            "status": "Pending",
            "created_at": int(time.time()),
        }
        return task_id
    else:
        sagemaker = boto3.client("sagemaker", region_name=AWS_REGION)
        # Em produção, usar runtime A2I: sagemaker-runtime / a2i-runtime conforme necessidade
        sagemaker.start_human_loop(
            HumanLoopName=task_name,
            FlowDefinitionArn=A2I_FLOW_ARN,
            HumanLoopInput={"InputContent": json.dumps(input_content)},
        )
        return task_name


# =========================
# Orquestração do Fluxo por Tipo de Processo
# =========================

def orchestrate_process(tenant_id: str, case_id: str, document_id: str, req: ProcessRequest) -> Dict[str, Any]:
    """Orquestra o fluxo end-to-end, disparando A2I quando confiança baixa / erro."""
    # Obtenha (ou crie) o caso
    case_key = build_keys(tenant_id, case_id)
    case = INMEM_CASES.get(case_key, {"tenant_id": tenant_id, "case_id": case_id, "documents": []})

    # Obtenha (ou crie) o documento
    doc = get_document_store(tenant_id, case_id, document_id) or {
        "tenant_id": tenant_id,
        "case_id": case_id,
        "document_id": document_id,
        "status": "RECEIVED",
        "metadata": req.metadata,
    }

    # Escreve auditoria de entrada
    write_audit(
        action=f"PROCESS_START:{req.process_type}",
        tenant_id=tenant_id,
        case_id=case_id,
        document_id=document_id,
        before=None,
        after=doc,
        actor="system",
        extra={"endpoint": "process"}
    )

    # Passo 1: Classificação via Bedrock (LLM)
    classification = bedrock_classify(text=json.dumps(req.metadata))
    doc_before = dict(doc)
    doc.update({
        "classification": classification,
        "status": "CLASSIFIED",
    })
    put_document_store(tenant_id, case_id, document_id, doc)

    # Auditoria da classificação
    write_audit(
        action="CLASSIFY",
        tenant_id=tenant_id,
        case_id=case_id,
        document_id=document_id,
        before=doc_before,
        after=doc,
        actor="llm/bedrock",
        extra={"model": BEDROCK_MODEL_ID}
    )

    # Se confiança baixa, aciona HITL (A2I)
    if classification.get("confidence", 0) < 0.85:
        task_payload = {
            "tenant_id": tenant_id,
            "case_id": case_id,
            "document_id": document_id,
            "metadata": req.metadata,
            "classification": classification,
            "reason": "LowConfidence",
        }
        task_id = start_a2i_human_loop(task_name=f"iabs-hitl-{document_id}", input_content=task_payload)
        doc_before = dict(doc)
        doc.update({"status": "HUMAN_REVIEW_PENDING", "human_task_id": task_id})
        put_document_store(tenant_id, case_id, document_id, doc)
        write_audit(
            action="HUMAN_REVIEW_REQUESTED",
            tenant_id=tenant_id,
            case_id=case_id,
            document_id=document_id,
            before=doc_before,
            after=doc,
            actor="system",
            extra={"a2i_task_id": task_id}
        )
        # Retorna informando que aguarda intervenção humana
        return {"status": "HUMAN_REVIEW_PENDING", "a2i_task_id": task_id, "next": f"/tenants/{tenant_id}/human-loop/{task_id}/callback"}

    # Passo 2: Integração externa (ex.: PJe/SEI/ComprasNet etc.) – aqui simulamos sucesso
    integration_result = {
        "protocol_id": f"PROTO-{uuid.uuid4().hex[:8].upper()}",
        "external_system": "PJe",
        "status": "OK"
    }
    doc_before = dict(doc)
    doc.update({"status": "EXTERNAL_INTEGRATED", "integration": integration_result})
    put_document_store(tenant_id, case_id, document_id, doc)

    # Auditoria da integração externa
    write_audit(
        action="EXTERNAL_INTEGRATION",
        tenant_id=tenant_id,
        case_id=case_id,
        document_id=document_id,
        before=doc_before,
        after=doc,
        actor="tool/pje-adapter",
        extra=integration_result
    )

    # Passo 3: Atualiza o caso
    case.setdefault("documents", [])
    if document_id not in case["documents"]:
        case["documents"].append(document_id)
    case["last_update"] = int(time.time())
    put_case_store(tenant_id, case_id, case)

    # Auditoria do case update
    write_audit(
        action="CASE_UPDATE",
        tenant_id=tenant_id,
        case_id=case_id,
        document_id=document_id,
        before=None,
        after=case,
        actor="system"
    )

    # Resposta final
    return {"status": "COMPLETED", "integration": integration_result, "classification": classification}


# =========================
# FastAPI App
# =========================
app = FastAPI(title="IABS SaaS – HITL (A2I) + Bedrock + Integrations", version="1.0.0")


@app.post("/tenants/{tenant_id}/cases/{case_id}/documents/{document_id}/process")
async def process_document(tenant_id: str, case_id: str, document_id: str, req: ProcessRequest):
    """Endpoint para iniciar o fluxo do processo por Documento (multi-tenant)."""
    try:
        result = orchestrate_process(tenant_id, case_id, document_id, req)
        return JSONResponse(result)
    except Exception as e:
        # Em caso de erro inesperado, registra auditoria e retorna 500
        write_audit(
            action="PROCESS_ERROR",
            tenant_id=tenant_id,
            case_id=case_id,
            document_id=document_id,
            before=None,
            after=None,
            actor="system",
            extra={"error": str(e)}
        )
        raise HTTPException(status_code=500, detail=f"Erro: {str(e)}")


@app.post("/tenants/{tenant_id}/human-loop/{task_id}/callback")
async def human_loop_callback(tenant_id: str, task_id: str, payload: HumanCallback):
    """Callback de intervenção humana: aplica correções, registra auditoria e retoma fluxo."""
    # Localiza a tarefa em memória (ou buscaria por A2I runtime)
    task = INMEM_HUMAN_TASKS.get(task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task não encontrada")

    # Marca como concluída
    task["status"] = "Completed"
    task["completed_at"] = int(time.time())

    # Extrai ids do input da tarefa
    case_id = task["input"]["case_id"]
    document_id = task["input"]["document_id"]

    # Busca documento e aplica correções
    key_parts = build_keys(tenant_id, case_id, document_id)
    doc = INMEM_DOCS.get(key_parts)
    if not doc:
        raise HTTPException(status_code=404, detail="Documento não encontrado para callback")

    doc_before = dict(doc)
    # Aplica correções vindas do humano
    doc.setdefault("human_reviews", []).append({
        "task_id": task_id,
        "responsible_user": payload.responsible_user,
        "corrections": payload.corrections,
        "notes": payload.notes,
        "timestamp": int(time.time()),
    })
    # Atualiza classificação se houver
    if "classification" in payload.corrections:
        doc["classification"] = payload.corrections["classification"]
    # Atualiza metadados se houver
    if "metadata" in payload.corrections:
        doc["metadata"] = payload.corrections["metadata"]

    # Marca documento como pronto para retomar a integração
    doc["status"] = "HUMAN_REVIEW_APPLIED"
    put_document_store(tenant_id, case_id, document_id, doc)

    # Auditoria da intervenção humana
    write_audit(
        action="HUMAN_REVIEW_APPLIED",
        tenant_id=tenant_id,
        case_id=case_id,
        document_id=document_id,
        before=doc_before,
        after=doc,
        actor=payload.responsible_user,
        extra={"task_id": task_id, "notes": payload.notes}
    )

    # Retoma integração externa (simulada)
    integration_result = {
        "protocol_id": f"PROTO-{uuid.uuid4().hex[:8].upper()}",
        "external_system": "PJe",
        "status": "OK_AFTER_HUMAN_REVIEW"
    }
    doc_before = dict(doc)
    doc.update({"status": "EXTERNAL_INTEGRATED", "integration": integration_result})
    put_document_store(tenant_id, case_id, document_id, doc)

    # Auditoria pós-integração
    write_audit(
        action="EXTERNAL_INTEGRATION",
        tenant_id=tenant_id,
        case_id=case_id,
        document_id=document_id,
        before=doc_before,
        after=doc,
        actor="tool/pje-adapter",
        extra=integration_result
    )

    return {"status": "COMPLETED_AFTER_REVIEW", "integration": integration_result}


@app.post("/simulate/error")
async def simulate_error_flow():
    """Simula um fluxo com baixa confiança para acionar HITL automaticamente."""
    os.environ["FORCE_LOW_CONF"] = "1"
    req = ProcessRequest(process_type="RecursoApelacao", metadata={"texto": "doc exemplo"})
    result = orchestrate_process("t-sim", "c-sim", "d-sim", req)
    return result


@app.get("/audit")
async def list_audit():
    """Lista registros de auditoria (somente SIMULATE)."""
    if not (SIMULATE or boto3 is None):
        raise HTTPException(status_code=403, detail="Habilite SIMULATE para listar auditoria em memória")
    return INMEM_AUDIT


@app.get("/store")
async def dump_store():
    """Mostra estado atual dos documentos e casos (somente SIMULATE)."""
    if not (SIMULATE or boto3 is None):
        raise HTTPException(status_code=403, detail="Habilite SIMULATE para inspecionar store em memória")
    return {"cases": INMEM_CASES, "documents": INMEM_DOCS, "human_tasks": INMEM_HUMAN_TASKS}
# ========================= =========================================
# Fim do arquivo    