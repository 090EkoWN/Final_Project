# Final Project IPSD: Platform Data Gempa

- Repositori: https://github.com/090EkoWN/Final_Project
- Dashboard: https://finalproject31122026.streamlit.app

## Menjalankan dashboard
1. `pip install -r requirements.txt`
2. Buat `.streamlit/secrets.toml` (jangan di-commit):

```toml
[supabase]
host = "aws-0-xxxx.pooler.supabase.com"
port = 5432
db = "postgres"
user = "postgres.<project-ref>"
password = "<password database>"
```

3. `streamlit run app.py`
