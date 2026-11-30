-- 05_email_notification.sql
-- Email summary of the pipeline, sent by Snowflake itself.
-- One-time setup. Part A needs ACCOUNTADMIN, part B runs as DATA_ENGINEER.
-- NOT run by the pipeline: run it yourself in a Snowsight worksheet ("Run all").

-- =====================================================================
-- PART A - ACCOUNTADMIN (once)
-- =====================================================================
-- USE ROLE ACCOUNTADMIN;

-- -- Recipients must be Snowflake users in this account whose email address is verified
-- -- (each person: Snowsight > profile menu > Settings > verify email).
-- CREATE NOTIFICATION INTEGRATION IF NOT EXISTS MYSTERY_SHOPPER_EMAIL_INT
--   TYPE = EMAIL
--   ENABLED = TRUE;

-- GRANT USAGE ON INTEGRATION MYSTERY_SHOPPER_EMAIL_INT TO ROLE DATA_ENGINEER;
-- GRANT EXECUTE TASK ON ACCOUNT TO ROLE DATA_ENGINEER;
-- GRANT CREATE PROCEDURE, CREATE TASK ON SCHEMA METRO_BRONZE_DB.MYSTERY_SHOPPER TO ROLE DATA_ENGINEER;

-- =====================================================================
-- PART B - DATA_ENGINEER
-- =====================================================================
USE ROLE DATA_ENGINEER;
USE WAREHOUSE WH_DATA_ENGINEER;
USE SCHEMA METRO_BRONZE_DB.MYSTERY_SHOPPER;

-- The list of people who get the email. Add or remove rows any time.
CREATE TABLE IF NOT EXISTS NOTIFY_RECIPIENTS (EMAIL VARCHAR);
INSERT INTO NOTIFY_RECIPIENTS VALUES ('kalash.shah@prowessconsulting.com'), ('ronish.shah@prowessconsulting.com');
-- DELETE FROM NOTIFY_RECIPIENTS WHERE EMAIL = 'person.two@company.com';

-- Summarises FILE_AUDIT for the last HOURS_BACK hours and emails it.
CREATE OR REPLACE PROCEDURE SP_SEND_PIPELINE_EMAIL(HOURS_BACK NUMBER DEFAULT 24)
  RETURNS VARCHAR
  LANGUAGE SQL
  EXECUTE AS CALLER
AS
$$
DECLARE
  recipients VARCHAR;
  since      TIMESTAMP_LTZ;
  n_files    NUMBER;
  n_loaded   NUMBER;
  n_rejected NUMBER;
  n_failed   NUMBER;
  status     VARCHAR;
  details    VARCHAR;
  subject    VARCHAR;
  body       VARCHAR;
BEGIN
  SELECT LISTAGG(EMAIL, ',') INTO :recipients FROM NOTIFY_RECIPIENTS;
  IF (recipients IS NULL) THEN
    RETURN 'No recipients in NOTIFY_RECIPIENTS - email not sent';
  END IF;

  since := DATEADD(hour, -1 * :HOURS_BACK, CURRENT_TIMESTAMP());

  -- latest attempt per file within the window
  SELECT COUNT(*),
         COALESCE(SUM(ROWS_LOADED), 0),
         COALESCE(SUM(ROWS_REJECTED), 0),
         COUNT_IF(STATUS = 'FAILED')
    INTO :n_files, :n_loaded, :n_rejected, :n_failed
    FROM (SELECT * FROM FILE_AUDIT
           WHERE PROCESSED_AT >= :since
           QUALIFY ROW_NUMBER() OVER (PARTITION BY FILE_NAME ORDER BY PROCESSED_AT DESC) = 1);

  SELECT LISTAGG(
           FILE_NAME || ' -> ' || STATUS
           || ' (read ' || COALESCE(ROWS_READ, 0)
           || ', loaded ' || COALESCE(ROWS_LOADED, 0)
           || ', rejected ' || COALESCE(ROWS_REJECTED, 0) || ')'
           || IFF(STATUS = 'FAILED', ' | ' || LEFT(COALESCE(MESSAGE, ''), 200), ''),
           CHR(10)) WITHIN GROUP (ORDER BY FILE_NAME)
    INTO :details
    FROM (SELECT * FROM FILE_AUDIT
           WHERE PROCESSED_AT >= :since
           QUALIFY ROW_NUMBER() OVER (PARTITION BY FILE_NAME ORDER BY PROCESSED_AT DESC) = 1);

  IF (n_files = 0) THEN
    status := 'NO NEW FILES';
  ELSEIF (n_failed > 0) THEN
    status := 'FAILED';
  ELSEIF (n_rejected > 0) THEN
    status := 'SUCCESS (some rows rejected)';
  ELSE
    status := 'SUCCESS';
  END IF;

  subject := '[' || status || '] Mystery Shopper pipeline';
  body := 'Mystery Shopper pipeline: ' || status || CHR(10)
       || 'Checked: ' || TO_VARCHAR(CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP()), 'YYYY-MM-DD HH24:MI') || ' UTC'
       || ' (last ' || :HOURS_BACK || ' hours)' || CHR(10) || CHR(10)
       || 'Files processed: ' || n_files || CHR(10)
       || 'Rows loaded: ' || n_loaded || CHR(10)
       || 'Rows rejected: ' || n_rejected || CHR(10)
       || 'Files failed: ' || n_failed || CHR(10) || CHR(10)
       || COALESCE(details, 'No files were processed in this period.');

  CALL SYSTEM$SEND_EMAIL('MYSTERY_SHOPPER_EMAIL_INT', :recipients, :subject, :body);
  RETURN 'Email sent: ' || status;
END;
$$;

-- Test it (sends a real email to everyone in NOTIFY_RECIPIENTS):
-- CALL SP_SEND_PIPELINE_EMAIL(72);

-- Optional: send it automatically every Monday at 14:00 UTC,
-- one hour after the Azure Function runs (13:00 UTC).
CREATE OR REPLACE TASK TASK_PIPELINE_EMAIL
  WAREHOUSE = WH_DATA_ENGINEER
  SCHEDULE = 'USING CRON * */5 * * 1 UTC'
AS
  CALL SP_SEND_PIPELINE_EMAIL(6);

ALTER TASK TASK_PIPELINE_EMAIL RESUME;
-- To stop it:  ALTER TASK TASK_PIPELINE_EMAIL SUSPEND;
