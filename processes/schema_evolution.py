# 1. Standard library imports (Python built-ins)
import os
import logging
from datetime import datetime as dt

# 2. Third-party imports
from google.cloud import bigquery
from sqlalchemy import text
import numpy as np

# 3. Local application/library specific imports
from processes.connections import connection_postgresql, connection_mysql


BQ_PROJECT_ID = os.environ.get("GCP_PROJECT_ID")

bq_client = bigquery.Client()

def insert_monitoring_events(operation: str, table: str, table_id: int, status: str) -> str: 
    session = connection_postgresql()
    today = dt.now()
    event = f"{operation} ON TABLE {table}"

    try:
        # Adicionamos "RETURNING id" (ou o nome da sua chave primária)
        query = text("""
            INSERT INTO public.monitoring_events (codigo_tabela, event, status, event_datetime) 
            VALUES (:codigo_tabela, :event, :status, :today) 
            RETURNING id_monitoring
        """)
        
        monitoring_data = {'codigo_tabela': table_id, 'event': event, 'status': status, 'today': today}
        
        result = session.execute(query, monitoring_data)
        inserted_id = result.scalar() 
        
        session.commit()
        return str(inserted_id)
    except Exception as e:
        logging.error(f"Error logging monitoring event: {e}")
        session.rollback()
        raise
    finally:
        session.close()
        



def evolve_schema(table_id: int, table_name: str, system: str, table_schema: str) -> bool:
    try:
        control_session = connection_postgresql()
        mysql_session = connection_mysql()
        
        logging.info(f"Starting schema evolution check for {table_name}")
        
        # Getting the source table schema
        sql_query = text("SELECT column_name, data_type, ordinal_position, coalesce(character_maximum_length,0), coalesce(numeric_precision,0), coalesce(numeric_scale,0), coalesce(datetime_precision,0) FROM INFORMATION_SCHEMA.COLUMNS WHERE table_schema = :schema_origem AND table_name = :tabela_origem")
        mysql_columns = mysql_session.execute(sql_query, {"tabela_origem": table_name, "schema_origem": table_schema}).fetchall()
        
        # Cheching if table exists
        if mysql_columns != []:
            logging.info(mysql_columns)
            logging.info(f"Table {table_name} exists in the database.")
        else:
            logging.error(f"Table {table_name} doesn't exist in the database.")
        
        mysql_col_names = [row[0].lower() for row in mysql_columns]
        
        #Getting the bigquery table schema
        bq_table_name = f"{system.lower()}_{table_name.lower()}"
        dataset_land = f"LAND_{system.upper()}"
        full_table_id_land = f"{BQ_PROJECT_ID}.{dataset_land}.{bq_table_name}"
        
        try:
            bq_table = bq_client.get_table(full_table_id_land)
            bq_col_names = [field.name.lower() for field in bq_table.schema]
        except Exception as e:
            logging.error(f"Table {full_table_id_land} not found for evolution. Error: {e}")
            return False

        #Identifying new columns in source schema
        new_columns = [row for row in mysql_columns if row[0].lower() not in bq_col_names]
        
        if not new_columns:
            logging.info(f"No schema changes detected for {table_name}.")
            return True
        
        logging.info(f"Detected {len(new_columns)} new columns for {table_name}: {[c[0] for c in new_columns]}")
        
        # Processing each new column found
        for col in new_columns:
            col_name = col[0].lower()
            source_data_type = col[1]
            
            sql_type = text("SELECT datatype_destino FROM public.transform_datatype WHERE lower(datatype_origem) = lower(:orig_type) LIMIT 1")
            target_type_row = control_session.execute(sql_type, {"orig_type": source_data_type}).fetchone()
            target_data_type = target_type_row[0].lower() if target_type_row else "string"
            
            #Updating LAND, RAW and TRUSTED bq tables
            datasets = [f"LAND_{system.upper()}", f"RAW_{system.upper()}", f"TRUSTED_{system.upper()}"]
            for ds in datasets:
                bq_type = "STRING" if "TRUSTED" not in ds else target_data_type
                alter_query = f"ALTER TABLE `{BQ_PROJECT_ID}.{ds}.{bq_table_name}` ADD COLUMN `{col_name}` {bq_type}"
                
                try:
                    bq_client.query(alter_query).result()
                    logging.info(f"Added column {col_name} ({bq_type}) to {ds}.{bq_table_name}.")
                    insert_monitoring_events('ALTER TABLE', f'{ds}.{bq_table_name}', table_id, 'OK')
                except Exception as e:
                    logging.error(f"Failed to add column {col_name} to BQ {ds}.{bq_table_name}: {e}")
                    insert_monitoring_events('ALTER TABLE', f'{ds}.{bq_table_name}', table_id, 'ERROR')
                    raise e
            
            # Inserting into table mapping the new columns
            try:
                insert_mapping = text("INSERT INTO public.table_mapping (codigo_tabela, ordinal_position, column_name, data_type, character_maximum_length, numeric_precision, numeric_scale, datetime_precision) VALUES (:codigo_tabela, :ordinal_position, :column_name, :data_type, :char_len, :num_prec, :num_scale, :date_prec)")
                control_session.execute(insert_mapping, { 'codigo_tabela': table_id, 'ordinal_position': col[2], 'column_name': col_name, 'data_type': source_data_type, 'char_len': col[3], 'num_prec': col[4], 'num_scale': col[5], 'date_prec': col[6] })
                control_session.commit()
                logging.info(f"Sucessfully updated table_mapping with new columns.")
                insert_monitoring_events('INSERT', 'table_mapping', table_id, 'OK')
            except Exception as e:
                logging.error(f"Error updating table_mapping for {col_name}: {e}")
                insert_monitoring_events('INSERT', 'table_mapping', table_id, 'ERROR')
                
        #Updating control table with the new table schema
        try:
            new_full_column_list = ",".join(mysql_col_names)
            update_control = text("UPDATE public.controle SET tabela_colunas_origem = :cols WHERE codigo = :codigo")
            control_session.execute(update_control, {"cols": new_full_column_list, "codigo": table_id})
            control_session.commit()
            logging.info(f"Sucessfully updated control table with the new {table_name} schema.")
            insert_monitoring_events('UPDATE', 'controle', table_id, 'OK')
        except Exception as e:
            logging.exception(f"Error updating control for {table_name}: {e}")
            insert_monitoring_events('UPDATE', 'controle', table_id, 'ERROR')
            raise e
        
        return {table_name: True}
            
    except Exception as e:
        logging.exception(f"Error during schema evolution for {table_name}: {e}")
        return {table_name: None}
    finally:
        control_session.close()
        mysql_session.close()
        