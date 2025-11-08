import os
import json
import boto3

# Cliente do Bedrock Runtime
bedrock_agent = boto3.client('bedrock-agent-runtime')

# Configurações por variável de ambiente
KNOWLEDGE_BASE_ID = os.environ.get("KNOWLEDGE_BASE_ID")
MODEL_ID = os.environ.get("MODEL_ID", "anthropic.claude-v3")  # Default: Claude 3

def lambda_handler(event, context):
    """
    Lambda Tool_RAG_Query:
    - Recebe uma consulta e opcionalmente contexto (tipo de documento)
    - Faz busca semântica na Knowledge Base via embeddings
    - Envia consulta + contexto + chunks relevantes para um LLM (Claude 3 ou Titan)
    - Retorna resposta e fontes
    """

    try:
        # Entrada
        query = event.get("query")
        document_type = event.get("document_type", None)

        if not query:
            return {
                "statusCode": 400,
                "body": json.dumps({"error": "Parâmetro 'query' é obrigatório"})
            }

        # Recupera documentos relevantes
        retrieved_docs = retrieve_documents(query)

        # Monta o prompt para o LLM
        augmented_prompt = build_augmented_prompt(query, document_type, retrieved_docs)

        # Chama o LLM via Bedrock
        llm_response = call_llm(augmented_prompt)

        return {
            "statusCode": 200,
            "body": json.dumps({
                "query": query,
                "document_type": document_type,
                "llm_response": llm_response,
                "sources": retrieved_docs
            })
        }

    except Exception as e:
        return {
            "statusCode": 500,
            "body": json.dumps({"error": str(e)})
        }


def retrieve_documents(query):
    """
    Busca semântica usando Knowledge Base do Amazon Bedrock
    Retorna chunks/documentos mais relevantes.
    """
    response = bedrock_agent.retrieve(
        knowledgeBaseId=KNOWLEDGE_BASE_ID,
        retrievalQuery={"text": query},
        retrievalConfiguration={"vectorSearchConfiguration": {"numberOfResults": 5}}
    )

    results = []
    for doc in response.get("retrievalResults", []):
        results.append({
            "text": doc.get("content", {}).get("text", ""),
            "score": doc.get("score", 0),
            "metadata": doc.get("metadata", {})
        })

    return results


def build_augmented_prompt(query, document_type, retrieved_docs):
    """
    Cria prompt para o LLM com base na consulta, contexto e chunks recuperados.
    """
    context_str = f"Tipo de documento: {document_type}\n" if document_type else ""
    chunks_str = "\n\n".join([f"Fonte {i+1}:\n{doc['text']}" for i, doc in enumerate(retrieved_docs)])
    prompt = f"""
Você é um assistente especializado em análise documental.
{context_str}
Baseado nas seguintes fontes recuperadas:
{chunks_str}

Pergunta: {query}

Forneça uma resposta detalhada, citando as fontes relevantes.
"""
    return prompt


def call_llm(prompt):
    """
    Faz a chamada ao LLM escolhido (Claude 3 ou Titan) via Bedrock.
    """
    bedrock_runtime = boto3.client('bedrock-runtime')

    response = bedrock_runtime.invoke_model(
        modelId=MODEL_ID,
        body=json.dumps({
            "prompt": prompt,
            "max_tokens": 500,
            "temperature": 0.2
        })
    )

    payload = json.loads(response["body"].read())
    return payload.get("completion", "")
# Fim do código