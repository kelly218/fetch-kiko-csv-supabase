import functions_framework
from google.cloud import bigquery
import requests
import io
import re

@functions_framework.http
def load_data(request):
    
    # --- CONFIGURATION ---
    table_id = "kiko-wireless-bigquery.dec_2025_kikony_csv_us_east4.products"
    # url = "http://www.kikowireless.com/kikony.csv"
    url = "http://www.kikowireless.com/all2025.csv"
    
    headers = {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36'
    }

    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.CSV,
        autodetect=True,
        write_disposition="WRITE_TRUNCATE",
        create_disposition="CREATE_IF_NEEDED",
        skip_leading_rows=1,
        allow_quoted_newlines=True,
        max_bad_records=1000
    )
    if hasattr(bigquery, "ColumnNameCharacterMap"):
        job_config.column_name_character_map = bigquery.ColumnNameCharacterMap.V2
    
    print(f"Starting download from {url}...")
    
    # Step 1: Download
    try:
        response = requests.get(url, headers=headers)
        response.raise_for_status()
    except Exception as e:
        return f"Download failed: {e}", 500
    
    # Step 2: Clean the Encoding
    print("Converting encoding...")
    try:
        text = response.content.decode('utf-8', errors='replace')
        lines = text.splitlines()
        if lines:
            raw = lines[0]
            delim = ","
            parts = [s.strip() for s in raw.split(delim)]
            out = []
            seen = {}
            for i, s in enumerate(parts):
                name = re.sub(r"[^A-Za-z0-9_]+", "_", s)
                name = re.sub(r"_+", "_", name).strip("_")
                if not name:
                    name = f"unnamed_{i+1}"
                if re.match(r"^[0-9]", name):
                    name = f"_{name}"
                if not re.match(r"^[A-Za-z_]", name):
                    name = f"_{name}"
                if len(name) > 300:
                    name = name[:300]
                base = name
                idx = 1
                while name.lower() in seen:
                    idx += 1
                    name = f"{base}_{idx}"
                seen[name.lower()] = 1
                out.append(name)
            lines[0] = ",".join(out)
            text = "\n".join(lines)
            schema = [bigquery.SchemaField(name, "STRING") for name in out]
            job_config.schema = schema
            job_config.autodetect = False
            job_config.field_delimiter = delim
        content_utf8 = text.encode('utf-8')
    except Exception as e:
        return f"Encoding failed: {e}", 500
    if request.args.get('dry_run') == '1':
        return "Dry run OK"

    # Step 3: Upload to BigQuery
    print("Uploading to BigQuery...")
    try:
        client = bigquery.Client()
        job = client.load_table_from_file(
            io.BytesIO(content_utf8), 
            table_id, 
            job_config=job_config
        )
        job.result() # Wait for completion
    except Exception as e:
        print(f"BigQuery Error: {e}")
        return f"BigQuery Error: {e}", 500
        
    # Success
    table = client.get_table(table_id)
    fields = ", ".join([f.name for f in table.schema[:6]])
    return f"Success! Loaded {table.num_rows} rows into {table_id}. Fields: {fields}"
