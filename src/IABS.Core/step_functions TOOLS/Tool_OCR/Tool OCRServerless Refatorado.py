# TOOL_OCR_serverless_refatorado.py
# ------------------------------------------------------------
# Versão otimizada para AWS Lambda / Serverless, com comentários
# linha-a-linha, aplicando as melhorias sugeridas:
#  - Remove dependências pesadas (sem PIL / concurrent.futures)
#  - Evita cache local em disco; opcional: cache em DynamoDB (TTL)
#  - PDFs processados de forma assíncrona (sem polling dentro da mesma execução)
#  - Tratamento de quotas/limites com retries do botocore
#  - Estrutura multi-tenant (IDTenant, IDCASE, IDDocumento)
#  - Integra com S3 e DynamoDB; sinaliza MOCK em caso de erro
#  - Inclui dois handlers:
#       submit_handler  -> dispara OCR (sync p/ imagem; async p/ PDF)
#       callback_handler-> consome SNS do Textract e finaliza o fluxo
# ------------------------------------------------------------

from __future__ import annotations  # permite hinting da própria classe (py>=3.7)

import os  # acesso a variáveis de ambiente
import json  # serialização/deserialização de JSON
import uuid  # geração de IDs únicos (IDDocumento)
import logging  # logs estruturados
import hashlib  # gerar chaves de cache determinísticas
from typing import Dict, Any, List, Optional, Tuple  # tipagem

import boto3  # SDK AWS
from botocore.config import Config  # configuração de retries/backoff
from botocore.exceptions import ClientError  # tratamento de erros AWS

# Configuração base de logging (nível INFO por padrão)
LOG = logging.getLogger(__name__)
LOG.setLevel(logging.INFO)

# ------------------------------------------------------------
# Utilitários leves para parse de resposta Textract
# (sem dependências pesadas)
# ------------------------------------------------------------

def _lines_from_blocks(blocks: List[Dict[str, Any]]) -> List[str]:
    """Extrai todas as linhas (BLOCKTYPE=LINE) como lista de strings."""
    return [b.get('Text', '') for b in blocks if b.get('BlockType') == 'LINE']


def _words_from_blocks(blocks: List[Dict[str, Any]]) -> List[str]:
    """Extrai todas as palavras (BLOCKTYPE=WORD)."""
    return [b.get('Text', '') for b in blocks if b.get('BlockType') == 'WORD']


def _tables_from_blocks(blocks: List[Dict[str, Any]]) -> List[List[List[str]]]:
    """Reconstrói tabelas de forma simples via ParentId/Relationships."""
    tables: List[List[List[str]]] = []  # lista de tabelas, cada uma sendo uma grade de strings
    id_map = {b.get('Id'): b for b in blocks if 'Id' in b}  # índice de blocos por Id
    for blk in blocks:  # percorre todos os blocos
        if blk.get('BlockType') == 'TABLE':  # identifica início de tabela
            # coleta células cuja ParentId é o Id da tabela
            cells = [b for b in blocks if b.get('BlockType') == 'CELL' and b.get('ParentId') == blk.get('Id')]
            if not cells:  # se não houver células, adiciona tabela vazia
                tables.append([])
                continue
            # determina dimensões máximas
            max_row = max(c.get('RowIndex', 1) for c in cells)
            max_col = max(c.get('ColumnIndex', 1) for c in cells)
            # cria grade vazia
            grid = [["" for _ in range(max_col)] for _ in range(max_row)]
            # para cada célula, concatena palavras filhas
            for cell in cells:
                words: List[str] = []
                for rel in cell.get('Relationships', []) or []:
                    if rel.get('Type') == 'CHILD':  # relacionamento filho -> WORD/SELECTION_ELEMENT
                        for cid in rel.get('Ids', []) or []:
                            child = id_map.get(cid)
                            if not child:
                                continue
                            if child.get('BlockType') == 'WORD':
                                words.append(child.get('Text', ''))
                            elif child.get('BlockType') == 'SELECTION_ELEMENT' and child.get('SelectionStatus') == 'SELECTED':
                                words.append('[X]')  # checkbox selecionado
                # posiciona texto na grade (ajustando índices baseados em 1)
                r = cell.get('RowIndex', 1) - 1
                c = cell.get('ColumnIndex', 1) - 1
                if 0 <= r < max_row and 0 <= c < max_col:
                    grid[r][c] = " ".join(words).strip()
            tables.append(grid)  # adiciona tabela reconstruída
    return tables


def _forms_from_blocks(blocks: List[Dict[str, Any]]) -> Dict[str, str]:
    """Extrai pares chave-valor (KEY_VALUE_SET)."""
    pairs: Dict[str, str] = {}  # dicionário final de pares
    id_map = {b.get('Id'): b for b in blocks if 'Id' in b}  # índice
    key_map: Dict[str, Dict[str, Any]] = {}  # blocos de chave
    value_map: Dict[str, Dict[str, Any]] = {}  # blocos de valor
    # separa blocos KEY e VALUE
    for b in blocks:
        if b.get('BlockType') == 'KEY_VALUE_SET':
            types = set(b.get('EntityTypes', []))
            if 'KEY' in types:
                key_map[b['Id']] = b
            elif 'VALUE' in types:
                value_map[b['Id']] = b
    # relaciona KEY->VALUE via Relationships do bloco KEY
    for kid, kblk in key_map.items():
        vblk: Optional[Dict[str, Any]] = None
        for rel in kblk.get('Relationships', []) or []:
            if rel.get('Type') == 'VALUE' and rel.get('Ids'):
                vblk = id_map.get(rel['Ids'][0])
                break
        if not vblk:
            continue  # sem par encontrado
        # concatena palavras das árvores CHILD de KEY e VALUE
        ktext = _concat_words_from_block(kblk, id_map)
        vtext = _concat_words_from_block(vblk, id_map)
        if ktext:  # só grava se houver texto de chave
            pairs[ktext] = vtext
    return pairs


def _concat_words_from_block(block: Dict[str, Any], id_map: Dict[str, Dict[str, Any]]) -> str:
    """Concatena todas as palavras filhas (CHILD) de um bloco."""
    words: List[str] = []
    for rel in block.get('Relationships', []) or []:
        if rel.get('Type') == 'CHILD':
            for cid in rel.get('Ids', []) or []:
                child = id_map.get(cid)
                if child and child.get('BlockType') == 'WORD':
                    words.append(child.get('Text', ''))
    return " ".join(words).strip()

# ------------------------------------------------------------
# Classe principal: TOOL_OCR (Serverless Friendly)
# ------------------------------------------------------------

class ToolOCR:
    """Camada de utilidade para acionar Textract no modelo serverless.

    - start_job: recebe um s3Uri e metadados multi-tenant e decide o caminho
      (imagem -> síncrono detect_document_text; PDF -> assíncrono start_*).
    - handle_textract_sns: consome o callback SNS e conclui a extração
      (pagina resultados, monta estruturas e persiste em S3/DynamoDB).
    - suporta sinalização MOCK em caso de erro para a UI.
    """

    def __init__(self) -> None:
        # Região a partir do ambiente (default: sa-east-1)
        self.region = os.environ.get('AWS_REGION', 'sa-east-1')  # região AWS
        # Config com retries padrão (standard) para lidar com quotas/transientes
        self._cfg = Config(retries={'max_attempts': 6, 'mode': 'standard'})  # retries/backoff
        # Clientes AWS reutilizados (melhor para cold start)
        self.textract = boto3.client('textract', region_name=self.region, config=self._cfg)  # Textract
        self.s3 = boto3.client('s3', region_name=self.region, config=self._cfg)  # S3
        self.ddb = boto3.resource('dynamodb', region_name=self.region)  # DynamoDB resource
        # Tabela principal para documentos (IDDocumento = HASH)
        self.ddb_table_name = os.environ['DDB_TABLE']  # nome da tabela vindo por env
        self.docs_table = self.ddb.Table(self.ddb_table_name)  # instância da tabela
        # Bucket que receberá o texto extraído
        self.text_bucket = os.environ['TEXT_BUCKET']  # bucket para /extracted
        # (Opcional) Nome do índice secundário para consultas por TextractJobId
        self.jobid_index = os.environ.get('DDB_TEXTRACTJOBID_INDEX')  # GSI opcional

    # ------------------------ API PÚBLICA ------------------------

    def start_job(self, s3_uri: str, meta: Optional[Dict[str, Any]] = None,
                  features: Optional[List[str]] = None) -> Dict[str, Any]:
        """Dispara OCR para um objeto no S3 e registra o item em DynamoDB.

        - Para imagens (png/jpg/jpeg/tif/tiff): usa **detect_document_text** (síncrono).
        - Para PDFs: usa **start_document_text_detection** (assíncrono) sem polling.
        - `features`: se incluir 'TABLES'/'FORMS', para PDF troca para **start_document_analysis**.
        """
        # Garante dicionário de metadados
        meta = meta or {}  # evita None
        # Extrai bucket e key da URI S3
        bucket, key = self._parse_s3_uri(s3_uri)  # parsing seguro
        # Deriva tenant/case do path (fallback caso meta não traga)
        parts = key.split('/')  # quebra por '/'
        tenant = meta.get('IDTenant') or (parts[1] if len(parts) > 1 else 'unknown')  # extrai tenant
        caseid = meta.get('IDCASE') or (parts[3] if len(parts) > 3 else 'unknown')  # extrai case
        # Cria um IDDocumento único
        doc_id = str(uuid.uuid4())  # UUIDv4
        # Persiste registro inicial no DynamoDB
        self._put_doc_item({
            'IDDocumento': doc_id,
            'IDTenant': tenant,
            'IDCASE': caseid,
            'OriginalS3': s3_uri,
            'Status': 'RECEIVED',
        })
        # Decide caminho por extensão
        lower = key.lower()  # normaliza case
        if lower.endswith(('.png', '.jpg', '.jpeg', '.tif', '.tiff')):  # imagem?
            # Para imagens, chamamos o endpoint síncrono (baixo tempo)
            try:
                LOG.info('detect_document_text (image) for %s', s3_uri)  # log informativo
                resp = self.textract.detect_document_text(Document={'S3Object': {'Bucket': bucket, 'Name': key}})  # chamada
                blocks = resp.get('Blocks', [])  # pega blocos
                text = "\n".join(_lines_from_blocks(blocks))  # agrega linhas
                # Grava texto no S3 para auditoria e etapas seguintes
                out_key = f'extracted/{tenant}/{caseid}/{doc_id}.txt'  # chave de saída
                self.s3.put_object(Bucket=self.text_bucket, Key=out_key, Body=text.encode('utf-8'))  # upload
                # Atualiza o documento no Dynamo com status e ponteiro S3
                self._update_doc_item(doc_id, {
                    'Status': 'TEXT_EXTRACTED',  # status final para imagem
                    'ExtractedTextS3': f's3://{self.text_bucket}/{out_key}',  # URI do texto
                })
                # Retorna payload para UI/API
                return {'docId': doc_id, 'status': 'TEXT_EXTRACTED'}  # fim (sync)
            except Exception as e:
                # Em caso de erro, marca MOCK e retorna
                LOG.exception('detect_document_text failed')  # log detalhado
                self._mark_mock(doc_id, reason='detect_text_failed', details=str(e))  # sinaliza mock
                return {'docId': doc_id, 'status': 'ERROR', 'mock': True, 'reason': 'detect_text_failed'}  # resposta
        # PDF: usar modo assíncrono (sem polling neste método)
        try:
            # Se o chamador requisitou TABLES/FORMS, usamos start_document_analysis
            use_analysis = bool(features and any(f in ('TABLES', 'FORMS') for f in features))  # flag
            if use_analysis:  # análise avançada
                LOG.info('start_document_analysis (PDF) for %s', s3_uri)  # log
                r = self.textract.start_document_analysis(
                    DocumentLocation={'S3Object': {'Bucket': bucket, 'Name': key}},  # localização do PDF
                    FeatureTypes=features  # ex.: ['TABLES','FORMS']
                )
            else:  # somente texto
                LOG.info('start_document_text_detection (PDF) for %s', s3_uri)  # log
                r = self.textract.start_document_text_detection(
                    DocumentLocation={'S3Object': {'Bucket': bucket, 'Name': key}}  # localização
                )
            job_id = r['JobId']  # captura JobId
            # Atualiza o item com JobId e status
            self._update_doc_item(doc_id, {'Status': 'TEXTRACT_STARTED', 'TextractJobId': job_id, 'Features': features or []})  # persistência
            # Responde com JobId; o callback SNS chamará handle_textract_sns()
            return {'docId': doc_id, 'status': 'TEXTRACT_STARTED', 'jobId': job_id}  # resposta
        except Exception as e:
            # Em caso de erro ao abrir o job, sinaliza mock
            LOG.exception('start_document_* failed')  # log
            self._mark_mock(doc_id, reason='textract_start_failed', details=str(e))  # marca mock
            return {'docId': doc_id, 'status': 'ERROR', 'mock': True, 'reason': 'textract_start_failed'}  # resposta

    def handle_textract_sns(self, sns_event: Dict[str, Any]) -> Dict[str, Any]:
        """Processa evento SNS do Textract e finaliza a extração (com paginação).

        - Identifica o JobId/status vindo no SNS
        - Localiza o documento por `TextractJobId` (GSI, se disponível)
        - Faz paginação segura (`NextToken`) para obter todos os blocos
        - Monta linhas/palavras/tabelas/formulários e persiste o resultado
        - Em caso de falha, marca MOCK para a UI
        """
        # Extrai a mensagem SNS (string JSON dentro de Records[0].Sns.Message)
        msg = json.loads(sns_event['Records'][0]['Sns']['Message'])  # parse do corpo SNS
        job_id = msg.get('JobId')  # captura JobId
        status = msg.get('Status')  # SUCCEEDED / FAILED / PARTIAL_SUCCESS
        # Se não sucedeu, marca mock e retorna
        if status != 'SUCCEEDED':  # verifica status
            self._mark_mock_by_job(job_id, reason='textract_job_failed', details=json.dumps(msg))  # marca mock
            return {'status': 'FAILED', 'jobId': job_id}  # resposta
        # Busca o documento atrelado ao JobId (preferir GSI a um scan)
        doc = self._find_doc_by_jobid(job_id)  # procura doc
        if not doc:  # se não achou
            LOG.error('No document found for JobId %s', job_id)  # log
            return {'status': 'NOT_FOUND', 'jobId': job_id}  # resposta
        # Extrai campos base
        doc_id = doc['IDDocumento']  # id do documento
        tenant = doc.get('IDTenant')  # tenant
        caseid = doc.get('IDCASE')  # case
        features = doc.get('Features') or []  # features requisitadas
        # Decide qual operação de paginação usar conforme a operação que iniciou o job
        use_analysis = bool(features and any(f in ('TABLES', 'FORMS') for f in features))  # se pediu análise
        # Contêiner de blocos para agregação
        all_blocks: List[Dict[str, Any]] = []  # lista de blocos
        # Paginação por NextToken; agora o job já está concluído, é seguro iterar
        next_token: Optional[str] = None  # token inicial
        try:
            while True:  # laço até não haver próximo token
                if use_analysis:  # rota de análise
                    resp = self.textract.get_document_analysis(JobId=job_id, NextToken=next_token) if next_token else self.textract.get_document_analysis(JobId=job_id)
                else:  # rota de detecção de texto
                    resp = self.textract.get_document_text_detection(JobId=job_id, NextToken=next_token) if next_token else self.textract.get_document_text_detection(JobId=job_id)
                all_blocks.extend(resp.get('Blocks', []))  # agrega blocos
                next_token = resp.get('NextToken')  # próximo token
                if not next_token:  # fim da paginação
                    break  # sai do laço
        except ClientError as e:
            # Tratamento para limites/transientes (já há retries do botocore)
            LOG.exception('Failed to page Textract results')  # log
            self._mark_mock(doc_id, reason='textract_page_failed', details=str(e))  # mock
            return {'status': 'ERROR', 'docId': doc_id, 'mock': True, 'reason': 'textract_page_failed'}  # resposta
        # Constrói estruturas finais a partir dos blocos
        lines = _lines_from_blocks(all_blocks)  # todas as linhas
        words = _words_from_blocks(all_blocks)  # todas as palavras
        text = "\n".join(lines)  # texto concatenado
        tables = _tables_from_blocks(all_blocks) if use_analysis and 'TABLES' in features else []  # tabelas
        forms = _forms_from_blocks(all_blocks) if use_analysis and 'FORMS' in features else {}  # formulários
        # Persiste o texto em S3 (para auditoria e etapas seguintes)
        out_key = f'extracted/{tenant}/{caseid}/{doc_id}.txt'  # chave
        self.s3.put_object(Bucket=self.text_bucket, Key=out_key, Body=text.encode('utf-8'))  # grava
        # Atualiza o item com resultados principais (evita salvar blocks brutos se muito grandes)
        self._update_doc_item(doc_id, {
            'Status': 'TEXT_EXTRACTED',  # status final da fase OCR
            'ExtractedTextS3': f's3://{self.text_bucket}/{out_key}',  # ponteiro S3
            'LineCount': len(lines),  # métrica
            'WordCount': len(words),  # métrica
            'HasTables': bool(tables),  # indicador
            'HasForms': bool(forms),  # indicador
            # Opcional: salvar um preview pequeno de tabelas/forms (não colocar blocks inteiros)
            'TablesPreview': tables[:1] if tables else [],  # primeira tabela
            'FormsPreview': {k: forms[k] for k in list(forms.keys())[:10]} if forms else {},  # até 10 pares
        })
        # Retorna payload final para a orquestração/consumidor
        return {
            'status': 'TEXT_EXTRACTED',  # status
            'docId': doc_id,  # id
            'jobId': job_id,  # job
            'mock': False,  # sem mock
        }  # fim

    # ------------------------ SUPORTES INTERNOS ------------------------

    def _parse_s3_uri(self, s3_uri: str) -> Tuple[str, str]:
        """Valida e quebra uma URI S3 (s3://bucket/key) em (bucket, key)."""
        if not s3_uri.startswith('s3://'):  # valida prefixo
            raise ValueError('URI S3 deve começar com s3://')  # erro claro
        bucket, key = s3_uri[5:].split('/', 1)  # separa bucket e key
        return bucket, key  # retorna tupla

    def _put_doc_item(self, item: Dict[str, Any]) -> None:
        """Escreve item do documento na tabela DynamoDB."""
        self.docs_table.put_item(Item=item)  # put simples; tabela com PK=IDDocumento

    def _update_doc_item(self, doc_id: str, attrs: Dict[str, Any]) -> None:
        """Atualiza atributos do documento por IDDocumento (UpdateExpression dinâmico)."""
        # Monta expressão de update de forma dinâmica: SET #k0=:v0, #k1=:v1, ...
        sets = []  # partes da expressão
        names = {}  # mapeia #kX -> atributo real
        values = {}  # mapeia :vX -> valor
        for i, (k, v) in enumerate(attrs.items()):  # itera atributos
            nk, nv = f'#k{i}', f':v{i}'  # placeholders
            sets.append(f'{nk}={nv}')  # adiciona SET
            names[nk] = k  # nome real
            values[nv] = v  # valor
        expr = 'SET ' + ', '.join(sets)  # expressão completa
        self.docs_table.update_item(
            Key={'IDDocumento': doc_id},  # chave primária
            UpdateExpression=expr,  # update dinâmico
            ExpressionAttributeNames=names,  # nomes
            ExpressionAttributeValues=values,  # valores
        )  # executa

    def _mark_mock(self, doc_id: str, reason: str, details: Optional[str] = None) -> None:
        """Marca um documento como MOCK no DynamoDB para que a UI exiba aviso."""
        self._update_doc_item(doc_id, {'Mock': True, 'MockReason': reason, 'MockDetails': details or ''})  # grava flags

    def _mark_mock_by_job(self, job_id: str, reason: str, details: Optional[str] = None) -> None:
        """Marca MOCK localizando o documento por TextractJobId (usa GSI se houver; senão, scan)."""
        doc = self._find_doc_by_jobid(job_id)  # localiza documento
        if doc:  # se encontrou
            self._mark_mock(doc['IDDocumento'], reason=reason, details=details)  # marca

    def _find_doc_by_jobid(self, job_id: str) -> Optional[Dict[str, Any]]:
        """Localiza documento pelo TextractJobId.

        - Preferir **GSI** (DDB_TEXTRACTJOBID_INDEX) para eficiência.
        - Se o índice não estiver definido, faz **scan** (custo maior), aceitável em ambientes pequenos.
        """
        if self.jobid_index:  # se GSI estiver configurado
            # Consulta eficiente pelo índice secundário (PartitionKey: TextractJobId)
            resp = self.docs_table.query(
                IndexName=self.jobid_index,  # nome do índice
                KeyConditionExpression=boto3.dynamodb.conditions.Key('TextractJobId').eq(job_id)  # chave
            )  # executa query
            items = resp.get('Items', [])  # pega itens
            return items[0] if items else None  # retorna primeiro
        # Fallback: scan com filtro (evitar em produção sem limites)
        resp = self.docs_table.scan(
            FilterExpression=boto3.dynamodb.conditions.Attr('TextractJobId').eq(job_id)  # filtro
        )  # executa scan
        items = resp.get('Items', [])  # itens
        return items[0] if items else None  # primeiro ou None

    # ------------------------ Cache opcional (DynamoDB) ------------------------

    def compute_cache_key(self, s3_uri: str, features: Optional[List[str]] = None) -> str:
        """Gera chave determinística de cache baseada em s3Uri + features."""
        sig = json.dumps({'s3': s3_uri, 'ft': sorted(features or [])}, sort_keys=True)  # assinatura
        return hashlib.sha256(sig.encode('utf-8')).hexdigest()  # sha256 hex

# ------------------------------------------------------------
# HANDLERS LAMBDA — prontos para Wire-up no SAM/CDK
# ------------------------------------------------------------

def submit_handler(event, context):
    """Handler para iniciar OCR.

    Espera payload:
    {
      "s3Uri": "s3://bucket/tenant/{IDTenant}/case/{IDCASE}/arquivo.pdf",
      "meta": {"IDTenant": "...", "IDCASE": "..."},
      "features": ["TABLES", "FORMS"]  # opcional (apenas para PDF)
    }
    """
    ocr = ToolOCR()  # instancia utilitário
    s3_uri = event['s3Uri']  # lê URI S3
    meta = event.get('meta')  # metadados opcionais
    features = event.get('features')  # features opcionais
    return ocr.start_job(s3_uri=s3_uri, meta=meta, features=features)  # delega


def callback_handler(event, context):
    """Handler para processar SNS do Textract após conclusão do job."""
    ocr = ToolOCR()  # instancia utilitário
    return ocr.handle_textract_sns(event)  # delega
