from pyspark.sql import SparkSession
from pyspark.sql.types import *
import requests
from requests.auth import HTTPBasicAuth
import pandas as pd
import argparse
import sys


def get_spark_session(app_name="Normandy_To_Zendesk_Providers_Create_Update"):
    return SparkSession.builder \
        .appName(app_name) \
        .config("spark.driver.extraClassPath", "/home/ubuntu/airflow/jars/sqljdbc42.jar") \
        .config("spark.sql.shuffle.partitions", 4) \
        .getOrCreate()



def fetch_providers_data(spark, host, port, user, password, database):
    
    jdbc_url = f"jdbc:sqlserver://{host}:{port};databaseName={database}"
    sql_query = """
       Select A.*, o.org_id From  (

            SELECT DISTINCT n.*,  z.user_id , 'Create' as flag
            FROM (
                SELECT DISTINCT provider_id,
                    LOWER(email) as email,
                    full_name as name,
                    provider_type,
                    account_role,
                    specialty,
                    site_id,
                    site_name,
                    phone_number as phone,
                    contract_type,
                    license
                    -- launce_owner as launch_owner,
                    --  ops_owner,
                    -- csm_owner,
                    --stage
                FROM aug_bi_staging.dbo.normandy_all_providers
                  where license not like '%AUGX%'

            ) n
            LEFT JOIN (
                SELECT DISTINCT zen_user_email AS email, zen_user_id as user_id
                FROM aug_bi_staging.dbo.zendesk_users
                WHERE zen_user_email IS NOT NULL
            ) z ON n.email = z.email
            WHERE z.email IS NULL 

            Union 

               SELECT 
                DISTINCT
                    n.provider_id,    
                    n.email,
                    name,
                    n.provider_type,         
                    n.account_role, 
                    n.specialty ,
                    n.site_id,
                    n.site_name,
               
                    n.phone,
                    n.contract_type , 
                    n.license,
                    z.user_id,
                    
                    'Update' as flag
                
            FROM 
                (SELECT DISTINCT 
                    
                    LOWER(email) AS email,
                    full_name as name,
                    provider_id,
                    provider_type,
                    account_role,
                    specialty,
                    site_id,
                    site_name ,
                    phone_number as phone,
                    contract_type,
                    license
                FROM aug_bi_staging.dbo.normandy_all_providers
                  where license not like '%AUGX%'

                ) AS n
            INNER JOIN 
                (SELECT DISTINCT 
                    zen_user_id as user_id,
                    LOWER(zen_user_email) AS email,
                    zen_user_name ,

                    provider_id,
                    site_id,
                    site_name,
                    provider_type,
                    account_role,
                    contract_type , 
                    specialty ,
                    phone ,
                    license,
                    zz.org_id,
                    o.org_id zendesk_org_id,
                    o.org_name

                FROM aug_bi_staging.dbo.zendesk_users zz
                Left join aug_bi_staging.dbo.zendesk_organizations o
                on o.org_id = ISNULL(zz.org_id,'')
                WHERE zen_user_email IS NOT NULL and zen_user_id is not NULL
                ) AS z
            ON n.email = z.email 


            WHERE
                
                
                ( ( n.site_id is not null and (ISNULL(z.site_id, '')        <> n.site_id ))OR
                    ( n.site_name is not null and (ISNULL(z.site_name, '')      <> n.site_name)) OR
                    ( n.name is not null and (ISNULL(z.zen_user_name, '')      <> n.name)) OR

                    ( n.provider_id is not null and (ISNULL(z.provider_id, '')    <> n.provider_id)) OR
                    ( n.provider_type is not null and (ISNULL(z.provider_type, '')  <> n.provider_type)) OR
                    ( n.account_role is not null and (ISNULL(z.account_role, '')   <> n.account_role) ) OR
                ( n.contract_type is not null and (ISNULL(z.contract_type, '')   <> n.contract_type)) OR
                    ( n.specialty is not null and (ISNULL(z.specialty, '')   <> n.specialty)) OR
                    ( n.phone is not null and (ISNULL(z.phone, '')   <> n.phone))OR
                    ( n.license is not null and (ISNULL(z.license, '')   <> n.license))) OR
                    ( z.org_id is null and n.site_name is not null)OR
                    ( z.site_name <> z.org_name)
) A 
            LEFT JOIN aug_bi_staging.dbo.zendesk_organizations o
                ON LOWER(o.org_name) = LOWER(A.site_name)
            where org_id is not null
    """
    
    df = spark.read \
        .format("jdbc") \
        .option("url", jdbc_url) \
        .option("query", sql_query) \
        .option("user", user) \
        .option("password", password) \
        .option("driver", "com.microsoft.sqlserver.jdbc.SQLServerDriver") \
        .load()
    
    
    return df.toPandas()


def zendesk_users_sync(df, zendesk_user, zendesk_password):
    print("Total Len :", len(df))
    if df.empty:
        print("[INFO] No users to create in Zendesk")
        return

    print("Create User :", (df["flag"] == 'Create').sum())
    print("Update User :", (df["flag"] == 'Update').sum())

    url = f"https://augmedix.zendesk.com/api/v2/users.json"
    headers = {"Accept": "application/json"}

    index = 0
    for index, row in df.iloc[::].iterrows():

        user_fields = {field: str(row[field]) 
                        for field in ["name","provider_id", "site_name", "site_id", "contract_type", "license",
                                        "provider_type", "specialty", "account_role", "phone"]
                        if pd.notna(row[field]) and str(row[field]).strip() != ""}

        payload = {
            "user": {
                "name": row.get("name"),
                "organization_id": int(row["org_id"]),
                "email": row.get("email")
            }
        }
        payload["user"]["user_fields"] = user_fields

        if user_fields:
            
            if row["flag"] == "Create":

                response = requests.post(url, json=payload, auth=HTTPBasicAuth(zendesk_user, zendesk_password), headers=headers)

                if response.status_code in [200, 201]:
                        
                        print(f"✅ Created: {row.get('name')} ({row.get('email')}) ({row['user_id']})")
                else:
                        print(f"❌ Failed for to create user: {row.get('name')} ({row.get('email')})")
                
                    
            else:
                update_url = f"https://augmedix.zendesk.com/api/v2/users/" + str(row["user_id"]) + ".json"
                response = requests.put(update_url, json=payload, headers=headers,  auth=HTTPBasicAuth(zendesk_user, zendesk_password))
                
                if response.status_code in [200, 201]:
                    print(f"✅ Updated user: {row['name']} {row['email']} {row['user_id']}")
                else:
                    print(f"❌ Failed to update user: {row['name']} ({row['email']})")
#        print(index)

        index = index + 1

        


def main():
    parser = argparse.ArgumentParser(description='Normandy Providers to Zendesk Sync')
    parser.add_argument('--zendesk_user', required=True, help='Zendesk username')
    parser.add_argument('--zendesk_password', required=True, help='Zendesk password')
    parser.add_argument('--sqlserver_host', required=True, help='SQL Server host')
    parser.add_argument('--sqlserver_port', required=True, help='SQL Server port')
    parser.add_argument('--sqlserver_user', required=True, help='SQL Server username')
    parser.add_argument('--sqlserver_password', required=True, help='SQL Server password')
    parser.add_argument('--sqlserver_database', required=True, help='SQL Server database')
    
    args = parser.parse_args()
    
    try:
        spark = get_spark_session()
        df = fetch_providers_data(
            spark, 
            args.sqlserver_host, 
            args.sqlserver_port,
            args.sqlserver_user, 
            args.sqlserver_password,
            args.sqlserver_database
            )

        print("[INFO] Pushing data in Zendesk...")
        zendesk_users_sync(df, args.zendesk_user, args.zendesk_password)
        

        
        
    except Exception as e:
        print(f"[ERROR] Failed to sync Normandy providers to Zendesk: {e}")
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()