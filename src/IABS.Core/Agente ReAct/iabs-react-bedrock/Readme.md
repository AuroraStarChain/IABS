Como o fluxo funciona (end-to-end) — sequência prática

ReActAgent (ou UI/API) chama a Step Function IABS_Orquestracao (start_execution) com payload:

{
  "IDTenant":"gov_sp","IDCase":"proc_2025_001","IDDocument":"doc_001",
  "s3_uri":"s3://iabs-uploads/gov_sp/case_001/doc_001.pdf"
}


StepFunction: TextractStarter (iabs_textract_starter):

Inicia Textract async StartDocumentTextDetection.

Retorna textract_job_id para o estado seguinte.

StateMachine → ComprehendStep (iabs_Comprehend):

Puxa resultados Textract (GetDocumentTextDetection) ou recebe document_text se já estiver pronto.

Executa reconhecimento básico de entidades (opcional).

Retorna text para o próximo passo.

StateMachine → AIAnalysis (decide_and_route_action):

Chama BERTimbau (SageMaker) para NER + Classificação.

Decide DocType.

Indexa o documento na Bedrock KB (via ingest_knowledge_base_documents) com metadados IDTenant/IDCase/IDDocument.

Persiste metadados em DynamoDB.

Retorna status final.

Consulta ad-hoc: a API GET /kb/{tenant}/{case}/{document} usa kb_get_handler para recuperar documentos indexados com filtros por metadados.

ReAct loop com Claude: quando a UI pedir uma análise, o Agente ReAct (ex.: agent_react_bedrock.py) pode:

Chamar kb_get_handler internamente (ou tools.kb_tool.retrieve_from_kb) para obter contexto.

Passar os trechos para claude_tool.ask_claude() para geração jurídico-inteligente (RAG).

4) Observações importantes (produção)

Textract async: melhor usar SNS->Lambda para notificar conclusão; Step Functions polling é anti-pattern. Aqui simplificamos para fluxo linear.

Padrão de erros: Step Function captura e falha (FailHandler). Você pode trocar por estado Retry ou Step Functions Catch que chama Lambda de compensação.

Segurança: endureça roles: limite permissões S3 por prefixo tenant/{id} e permita apenas sagemaker:InvokeEndpoint para os endpoints necessários.

Batching / Throughput: Textract async com Step Functions + SQS para escalonar; monitore quotas Textract/SageMaker/Bedrock.

Multitenancy: sempre inclua IDTenant ao indexar (metadata) e no filtro do KB.

MOCK: quando qualquer ferramenta crítica falhar (BERTimbau/Bedrock), marque registro com Mock=true e retorne mock:true para UI exibir banner.