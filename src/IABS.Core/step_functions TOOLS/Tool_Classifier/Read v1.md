Versão aprimorada do Tool_Classifier.py já incluindo esses parâmetros extras (CaseID, TenantID, SubType etc.) para alinhar 100% ao documento,
**hoje a classificacao esta baseada em  regras de palavras-chave fixas** ("petição", "sentença", "recurso", etc.) para decidir o ProcessType e SubType. 

**Para Roadmap:**
Resumindo

A compatibilidade futura garante que o Tool_Classifier.py:

Funcione agora (MVP com regras simples).

Evolua naturalmente para modelos ML (Comprehend Custom / SageMaker) sem quebrar o contrato de saída com a Step Function.

Permita ao IABS atender diferentes tribunais e domínios sem ter que manter listas intermináveis de palavras-chave.