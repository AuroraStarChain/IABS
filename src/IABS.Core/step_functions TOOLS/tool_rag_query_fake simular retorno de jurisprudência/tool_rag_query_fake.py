import json

def lambda_handler(event, context):
    """
    Tool_RAG_Query fake:
    Retorna jurisprudência e leis simuladas para teste local.
    """
    query = event.get("query", "Consulta não informada")

    referencias = [
        {
            "tipo": "Lei",
            "referencia": "Art. 186 do Código Civil",
            "descricao": "Aquele que, por ação ou omissão voluntária, negligência ou imprudência, causar dano a outrem, comete ato ilícito."
        },
        {
            "tipo": "Jurisprudência",
            "referencia": "STJ - REsp 123456/2021",
            "descricao": "Reconhecimento de danos morais em acidentes de trânsito, com base em responsabilidade civil objetiva."
        },
        {
            "tipo": "Súmula",
            "referencia": "Súmula 37 do STJ",
            "descricao": "São cumuláveis as indenizações por dano material e dano moral oriundos do mesmo fato."
        }
    ]

    return {
        "statusCode": 200,
        "body": json.dumps({
            "consulta": query,
            "resultados": referencias
        }, ensure_ascii=False)
    }
