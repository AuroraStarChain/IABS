Este código completo implementa:

Arquitetura HITL completa com Amazon A2I, Bedrock e Step Functions 167

Processamento de documentos com extração de texto e análise com LLM

Revisão humana integrada com Amazon A2I 1

Testes com SAM Local para desenvolvimento e debugging 49

Simulação de dados em caso de erro para testes

Step Function para orquestração do fluxo 36

Infraestrutura como código com template SAM

DEPLOY
criei no canvas os arquivos prontos para você baixar/usar:

app.py (entrypoint do CDK que instancia a stack já criada)

requirements.txt (dependências recomendadas)

README com instruções passo-a-passo para bootstrap, synth e cdk deploy

O conteúdo está no documento chamado “IABS-CDK-App-and-Deploy-Instructions” no espaço à direita — abra-o para copiar os arquivos.

FALTA:

Gerar um github/workflows/cdk-deploy.yml para CI/CD com GitHub Actions que faz cdk synth e cdk deploy automaticamente.

(Opcional) Atualizar o FlowDefinition do A2I com um template S3 e workteam ARN se você me passar os ARNs.

Gerar políticas IAM ainda mais restritas para o role criado.