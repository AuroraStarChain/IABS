import boto3
import json

comprehend = boto3.client('comprehend', region_name='us-east-1')

def analyze_document_content(text):
    result = {}

    # Detect language
    lang_response = comprehend.detect_dominant_language(Text=text)
    language_code = lang_response['Languages'][0]['LanguageCode']
    result['language'] = language_code

    # Detect entities
    entity_response = comprehend.detect_entities(Text=text, LanguageCode=language_code)
    result['entities'] = entity_response['Entities']

    # Detect key phrases
    key_phrases_response = comprehend.detect_key_phrases(Text=text, LanguageCode=language_code)
    result['key_phrases'] = key_phrases_response['KeyPhrases']

    # Detect sentiment
    sentiment_response = comprehend.detect_sentiment(Text=text, LanguageCode=language_code)
    result['sentiment'] = sentiment_response['Sentiment']
    result['sentiment_score'] = sentiment_response['SentimentScore']

    return result


# Exemplo de uso:
if __name__ == "__main__":
    # Este texto virá da etapa anterior (OCR com Textract)
    with open("ocr_output.txt", "r", encoding="utf-8") as f:
        text = f.read()

    analysis_result = analyze_document_content(text)

    # Persistir ou imprimir o resultado
    print(json.dumps(analysis_result, indent=4, ensure_ascii=False))
