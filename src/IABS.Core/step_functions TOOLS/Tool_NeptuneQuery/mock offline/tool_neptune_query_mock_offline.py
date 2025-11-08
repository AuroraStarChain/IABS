import json
import os

# Simula Neptune em memória
graph_db = {
    "vertices": [],
    "edges": []
}

def criar_vertice(label, properties):
    vertex = {
        "id": len(graph_db["vertices"]) + 1,
        "label": label,
        "properties": properties
    }
    graph_db["vertices"].append(vertex)
    return vertex

def consultar_vertices(label):
    return [v for v in graph_db["vertices"] if v["label"] == label]

def lambda_handler(event, context):
    offline_mode = os.getenv("OFFLINE_MODE", "false").lower() == "true"

    operation = event.get("operation", "").lower()
    label = event.get("label", "")
    properties = event.get("properties", {})
    gremlin_query = event.get("gremlin_query", "")

    try:
        if offline_mode:
            if operation == "create_vertex":
                if not label:
                    return {"statusCode": 400, "body": "Falta 'label' para criar vértice."}
                vertex = criar_vertice(label, properties)
                return {"statusCode": 200, "body": json.dumps({"message": "Vértice criado (mock).", "vertex": vertex})}

            elif operation == "query":
                # Só suporta consultas simples g.V().hasLabel('LABEL')
                if "hasLabel" in gremlin_query:
                    # Extrair label da query - simples regex
                    import re
                    m = re.search(r"hasLabel\('(.+?)'\)", gremlin_query)
                    if m:
                        qlabel = m.group(1)
                        results = consultar_vertices(qlabel)
                        return {"statusCode": 200, "body": json.dumps(results)}
                return {"statusCode": 400, "body": "Query mock não suportada."}

            else:
                return {"statusCode": 400, "body": f"Operação '{operation}' não suportada no modo offline."}

        else:
            # Aqui viria a implementação real com gremlin-python e Neptune
            return {"statusCode": 501, "body": "Modo online não implementado neste mock."}

    except Exception as e:
        return {"statusCode": 500, "body": str(e)}
# Mock Offline para Tool_NeptuneQuery
    # Simula operações de criação e consulta em um banco de dados Neptune usando Gremlin    