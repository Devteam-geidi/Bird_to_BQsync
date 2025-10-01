import os
from datetime import datetime, timezone
from fastapi import Header
import requests
from fastapi import FastAPI, HTTPException
from google.cloud import bigquery
from google.oauth2 import service_account
from dotenv import load_dotenv

load_dotenv()  # reads .env from the working directory

app = FastAPI(title="Bird CRM → BigQuery Sync", version="1.0.0")

# -------- Configuration (env-driven; preserves your defaults/structure) --------
# Required:
#   BIRD_ACCESS_KEY             -> e.g. "pRv...sn" (DON'T hardcode; set as env)
#   GOOGLE_APPLICATION_CREDENTIALS -> path to your SA JSON (or set KEY_PATH below)
#
# Optional:
#   BIRD_WORKSPACE_ID           -> defaults to your workspace id
#   BQ_DATASET_ID               -> defaults to "Bird_Contacts"
#   BQ_MAIN_TABLE               -> defaults to "contacts"
#   BQ_STAGING_TABLE            -> defaults to "contacts_staging"
#   KEY_PATH                    -> fallback path to SA JSON if GOOGLE_APPLICATION_CREDENTIALS unset
#

BIRD_WORKSPACE_ID = os.getenv("BIRD_WORKSPACE_ID", "27356131-985c-4726-ad45-39e9529561f1")
BIRD_ACCESS_KEY = os.getenv("BIRD_ACCESS_KEY")  # required

KEY_PATH = (
    os.getenv("GOOGLE_APPLICATION_CREDENTIALS")
    or os.getenv("KEY_PATH")  # optional fallback
    # or r"c:\Users\joann\OneDrive - Geidi\Desktop\CashDirectt\Local-setup\geidi-cashdirect-dw-5efb736cfb11.json"  # <-- avoid hardcoding secrets
)

BQ_DATASET_ID = os.getenv("BQ_DATASET_ID", "Bird_Contacts")
BQ_MAIN_TABLE_NAME = os.getenv("BQ_MAIN_TABLE", "contacts")
BQ_STAGING_TABLE_NAME = os.getenv("BQ_STAGING_TABLE", "contacts_staging")

LIMIT = 100  # keeps your original pagination size


def _make_bq_client():
    key_path = os.getenv("GOOGLE_APPLICATION_CREDENTIALS") or os.getenv("KEY_PATH")
    if key_path:  # local/dev
        creds = service_account.Credentials.from_service_account_file(key_path)
        return bigquery.Client(credentials=creds, project=creds.project_id), creds.project_id
    # Cloud Run: use Application Default Credentials (service account)
    client = bigquery.Client()
    return client, client.project


def _bird_base_url() -> str:
    return f"https://api.bird.com/workspaces/{BIRD_WORKSPACE_ID}/contacts"


@app.get("/health")
def health():
    return {"status": "ok"}


@app.post("/run")
def run_sync(x_bird_access_key: str | None = Header(default=None)):
    bird_access_key = os.getenv("BIRD_ACCESS_KEY") or x_bird_access_key
    """
    Runs the exact same pipeline logic you had:
    - Fetch Bird contacts with pagination
    - Filter to created/updated today or yesterday (UTC)
    - Load to staging (truncate)
    - Merge into main on updatedat being newer
    Returns a summary JSON.
    """
    if not bird_access_key:
        raise HTTPException(status_code=500, detail="BIRD_ACCESS_KEY not set.")
    headers = {"Authorization": f"AccessKey {bird_access_key}"}

    try:
        client, project_id = _make_bq_client()
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

    dataset_id = BQ_DATASET_ID
    main_table = f"{project_id}.{dataset_id}.{BQ_MAIN_TABLE_NAME}"
    staging_table = f"{project_id}.{dataset_id}.{BQ_STAGING_TABLE_NAME}"

    # Today's date in UTC (preserves your logic)
    today = datetime.now(timezone.utc).date()
    yesterday = today.fromordinal(today.toordinal() - 1)

    # Bird configuration (preserves your headers & structure)
    base_url = _bird_base_url()
    headers = {"Authorization": f"AccessKey {BIRD_ACCESS_KEY}"}

    page_token = None
    filtered_contacts = []

    # Your schema (kept verbatim though not referenced directly by the load job)
    schema = [
        bigquery.SchemaField("firstname", "STRING"),
        bigquery.SchemaField("lastname", "STRING"),
        bigquery.SchemaField("displayname", "STRING"),
        bigquery.SchemaField("emailaddress", "STRING"),
        bigquery.SchemaField("gender", "STRING"),
        bigquery.SchemaField("loanstatus", "STRING"),
        bigquery.SchemaField("phonenumber", "STRING"),
        bigquery.SchemaField("birthday", "TIMESTAMP"),
        bigquery.SchemaField("city", "STRING"),
        bigquery.SchemaField("postalcode", "STRING"),
        bigquery.SchemaField("state", "STRING"),
        bigquery.SchemaField("tk_countryofcitizenship", "STRING"),
        bigquery.SchemaField("tk_apartmentnumber1", "STRING"),
        bigquery.SchemaField("tk_citizenship", "STRING"),
        bigquery.SchemaField("tk_customerid", "STRING"),
        bigquery.SchemaField("tk_education", "STRING"),
        bigquery.SchemaField("tk_existing_customer", "STRING"),
        bigquery.SchemaField("tk_maritalstatus", "STRING"),
        bigquery.SchemaField("tk_middlename", "STRING"),
        bigquery.SchemaField("tk_primaryincome", "STRING"),
        bigquery.SchemaField("tk_streetname", "STRING"),
        bigquery.SchemaField("tk_streetnumber1", "STRING"),
        bigquery.SchemaField("tk_streettype", "STRING"),
        bigquery.SchemaField("tk_suffix", "STRING"),
        bigquery.SchemaField("tk_applicationscore1", "STRING"),
        bigquery.SchemaField("tk_bankstatementscore1", "STRING"),
        bigquery.SchemaField("tk_collectabilityrating", "STRING"),
        bigquery.SchemaField("tk_driverlicense1", "STRING"),
        bigquery.SchemaField("tk_starrating", "STRING"),
        bigquery.SchemaField("contactid", "STRING"),
        bigquery.SchemaField("createdat", "TIMESTAMP"),
        bigquery.SchemaField("updatedat", "TIMESTAMP"),
    ]

    # --- Step 1: Fetch all contacts with pagination (unchanged logic) ---
    while True:
        params = {"limit": LIMIT}
        if page_token:
            params["pageToken"] = page_token

        response = requests.get(base_url, headers=headers, params=params, timeout=60)
        if response.status_code >= 400:
            # surface Bird API error
            raise HTTPException(
                status_code=502,
                detail=f"Bird API error {response.status_code}: {response.text[:500]}",
            )

        data = response.json()
        contacts = data.get("results", [])

        for c in contacts:
            created_at = c.get("createdAt")
            updated_at = c.get("updatedAt")

            # Parse ISO strings to datetime (unchanged)
            created_at_date = (
                datetime.fromisoformat(created_at.replace("Z", "+00:00")).date()
                if created_at
                else None
            )
            updated_at_date = (
                datetime.fromisoformat(updated_at.replace("Z", "+00:00")).date()
                if updated_at
                else None
            )

            # Keep only if created or updated today or yesterday (unchanged)
            if (created_at_date in [today, yesterday]) or (updated_at_date in [today, yesterday]):
                filtered_contacts.append(c)

        page_token = data.get("nextPageToken")
        if not page_token:
            break

    # --- Step 2: Prepare rows for BigQuery (unchanged mapping) ---
    rows = []
    for c in filtered_contacts:
        if "attributes" not in c:
            continue  # skip invalid entry

        attr = c["attributes"]
        rows.append({
            "contactid": c["id"],
            "firstname": attr.get("firstName"),
            "lastname": attr.get("lastName"),
            "displayname": attr.get("displayName"),
            "emailaddress": attr.get("emailaddress", [None])[0],
            "gender": attr.get("gender"),
            "loanstatus": attr.get("loanstatus"),
            "phonenumber": attr.get("phonenumber", [None])[0],
            "birthday": attr.get("birthday"),
            "city": attr.get("city"),
            "postalcode": attr.get("postalCode"),
            "state": attr.get("state"),
            "tk_countryofcitizenship": attr.get("tk_Countryofcitizenship"),
            "tk_apartmentnumber1": attr.get("tk_apartmentnumber1"),
            "tk_citizenship": attr.get("tk_citizenship"),
            "tk_customerid": attr.get("tk_customerid"),
            "tk_education": attr.get("tk_education"),
            "tk_existing_customer": attr.get("tk_existing_customer"),
            "tk_maritalstatus": attr.get("tk_maritalstatus"),
            "tk_middlename": attr.get("tk_middlename"),
            "tk_primaryincome": attr.get("tk_primaryincome"),
            "tk_streetname": attr.get("tk_streetname"),
            "tk_streetnumber1": attr.get("tk_streetnumber1"),
            "tk_streettype": attr.get("tk_streettype"),
            "tk_suffix": attr.get("tk_suffix"),
            "tk_applicationscore1": attr.get("tk_applicationscore1"),
            "tk_bankstatementscore1": attr.get("tk_bankstatementscore1"),
            "tk_collectabilityrating": attr.get("tk_collectabilityrating"),
            "tk_driverlicense1": attr.get("tk_driverslicense1"),  # note: preserves your original key (driverslicense1)
            "tk_starrating": attr.get("tk_starrating"),
            "createdat": c.get("createdAt"),
            "updatedat": c.get("updatedAt")
        })

    # --- Step 3: Upload to staging table (overwrite) ---
    job_config = bigquery.LoadJobConfig(
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        autodetect=False
    )
    load_job = client.load_table_from_json(rows, staging_table, job_config=job_config)
    load_job.result()  # wait until done

    # --- Step 4: Merge with updatedat check (unchanged SQL) ---
    merge_sql = f"""
    MERGE `{main_table}` T
    USING `{staging_table}` S
    ON T.contactid = S.contactid
    WHEN MATCHED AND S.updatedat > T.updatedat THEN
      UPDATE SET
        firstname = S.firstname,
        lastname = S.lastname,
        displayname = S.displayname,
        emailaddress = S.emailaddress,
        gender = S.gender,
        loanstatus = S.loanstatus,
        phonenumber = S.phonenumber,
        birthday = S.birthday,
        city = S.city,
        postalcode = S.postalcode,
        state = S.state,
        tk_countryofcitizenship = S.tk_countryofcitizenship,
        tk_apartmentnumber1 = S.tk_apartmentnumber1,
        tk_citizenship = S.tk_citizenship,
        tk_customerid = S.tk_customerid,
        tk_education = S.tk_education,
        tk_existing_customer = S.tk_existing_customer,
        tk_maritalstatus = S.tk_maritalstatus,
        tk_middlename = S.tk_middlename,
        tk_primaryincome = S.tk_primaryincome,
        tk_streetname = S.tk_streetname,
        tk_streetnumber1 = S.tk_streetnumber1,
        tk_streettype = S.tk_streettype,
        tk_suffix = S.tk_suffix,
        tk_applicationscore1 = S.tk_applicationscore1,
        tk_bankstatementscore1 = S.tk_bankstatementscore1,
        tk_collectabilityrating = S.tk_collectabilityrating,
        tk_driverlicense1 = S.tk_driverlicense1,
        tk_starrating = S.tk_starrating,
        createdat = S.createdat,
        updatedat = S.updatedat
    WHEN NOT MATCHED THEN
      INSERT (
        contactid, firstname, lastname, displayname, emailaddress, gender,
        loanstatus, phonenumber, birthday, city, postalcode, state,
        tk_countryofcitizenship, tk_apartmentnumber1, tk_citizenship, tk_customerid,
        tk_education, tk_existing_customer, tk_maritalstatus, tk_middlename,
        tk_primaryincome, tk_streetname, tk_streetnumber1, tk_streettype,
        tk_suffix, tk_applicationscore1, tk_bankstatementscore1, tk_collectabilityrating,
        tk_driverlicense1, tk_starrating, createdat, updatedat
      )
      VALUES (
        S.contactid, S.firstname, S.lastname, S.displayname, S.emailaddress, S.gender,
        S.loanstatus, S.phonenumber, S.birthday, S.city, S.postalcode, S.state,
        S.tk_countryofcitizenship, S.tk_apartmentnumber1, S.tk_citizenship, S.tk_customerid,
        S.tk_education, S.tk_existing_customer, S.tk_maritalstatus, S.tk_middlename,
        S.tk_primaryincome, S.tk_streetname, S.tk_streetnumber1, S.tk_streettype,
        S.tk_suffix, S.tk_applicationscore1, S.tk_bankstatementscore1, S.tk_collectabilityrating,
        S.tk_driverlicense1, S.tk_starrating, S.createdat, S.updatedat
      )
    """
    client.query(merge_sql).result()

    return {
        "filtered_contacts_count": len(filtered_contacts),
        "rows_loaded_to_staging": len(rows),
        "staging_table": staging_table,
        "main_table": main_table,
        "merge_completed": True,
        "time_utc": datetime.now(timezone.utc).isoformat(),
    }


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="0.0.0.0", port=8000)
