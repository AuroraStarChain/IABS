**TOOL_Similarity_v2.py,** já com:

Integração Amazon Bedrock para geração dinâmica de embeddings;

Pré-processamento e validação semântica com BERTimbau via SageMaker;

Suporte multi-tenant (TenantID, CaseID, ProcessType);

Compatibilidade com parâmetros 2STE;

Comentários detalhados em português, linha a linha.

v2
Notas importantes, recomendações e próximos passos

Ajuste do mapping do OpenSearch

O código assume que o índice tem um campo vetorial (embedding_vector ou similar) compatível com a função cosineSimilarity do OpenSearch/ES plugin. Verifique o mapping do seu índice e ajuste a query opensearch_vector_search() conforme sua versão/ferramenta (OpenSearch native kNN, vector plugin ou Elasticsearch vector capabilities).

Dependências

requests e requests-aws4auth são altamente recomendadas para chamadas HTTP assinadas ao OpenSearch. Em Lambda, inclua via layer ou pacote junto ao deployment.

Bedrock & SageMaker

A integração com Bedrock (invoke_model) pode variar conforme a versão do boto3/bedrock runtime. Teste localmente e ajuste o parsing da resposta (resp["body"]) conforme o schema retornado.

Configure endpoints SageMaker (embedding / reranking) ajustando payload/Content-Type conforme o modelo.

Cache & TTL

Para reduzir custo, configure TTL na tabela CACHE_TABLE (atributo TTL do DynamoDB) para expirar embeddings antigos.

Segurança e Multitenancy

Certifique-se de que os links retornados (LinkToCaseData) respeitem permissões do tenant. Não expor links de outros tenants.

Se necessário, filtre corpus por TenantID no momento da busca (armazenando tenant_id nos docs do OpenSearch) para garantir isolamento.

Reranking

Reranking via cross-encoder (BERTimbau) melhora precisão, mas é mais caro. Use só para top_k reduzido (ex.: 10-50 candidatos).

Teste e validação

Crie datasets de teste com casos conhecidos para calibrar SimilarityThreshold. Em contexto jurídico, thresholds entre 0.75–0.92 costumam ser testados; ajuste empiricamente.
assos operacionais após colar o arquivo no Lambda

Variáveis de ambiente: configure todas as ENV citadas no topo do arquivo (OPENSEARCH_ENDPOINT, EMBED_FIELD_NAME, CACHE_TABLE, etc.).

Permissões IAM (mínimo):

dynamodb:GetItem, dynamodb:PutItem (CACHE_TABLE)

s3:GetObject, s3:PutObject (OUTPUT_S3_BUCKET, se usado)

sagemaker:InvokeEndpoint

bedrock:InvokeModel (se usar Bedrock)

Permissão de rede / VPC para alcançar OpenSearch (se for VPC endpoint)

Dependências: se usar OpenSearch HTTP signed requests, inclua requests e requests-aws4auth no deployment package (layer ou zip).

Mapping OpenSearch: confirme que seu índice tem o campo definido (EMBED_FIELD_NAME) com vetor compatível e que o script cosineSimilarity seja suportado pela versão instalada (ajuste query se usar kNN plugin).

Criar TTL no CACHE_TABLE: habilite atributo de TTL expires_at na tabela DynamoDB para limpeza automática.