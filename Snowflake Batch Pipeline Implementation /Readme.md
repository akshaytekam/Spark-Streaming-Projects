# Snowflake Batch Pipeline Implementation:

### Project overview:
**Project name:** Retail Sales Batch Ingestion Pipeline

Imagine we work for a retail company. Every day, its operational system generates CSV files containing customer orders. These files are uploaded to ADLS, and our job is to ingest them into Snowflake.

**Business scenario:**
- Source system generates daily order CSV files.
- Files are uploaded to Azure Data Lake Storage.
- Snowflake accesses ADLS using an Azure Storage Integration.
- We load the files into Snowflake staging tables.
- We validate and clean the data.
- We transform it into analytics-ready tables.
- Business users access the final data for reporting.

### Technology stack:

Component	                      Technology
---------                       -----------
Source storage	                Azure Data Lake Storage Gen2
Cloud authentication	          Azure Storage Integration
File format	                    CSV
Ingestion	                      Snowflake COPY INTO
Data warehouse	                Snowflake Free Edition
Transformation	                Snowflake SQL
Scheduling	                    Snowflake Tasks (optional later)
Reporting	                      Power BI (optional)

We'll create three Schemas:
```text
CREATE SCHEMA RAW;
CREATE SCHEMA STAGING;
CREATE SCHEMA ANALYTICS;
```

## Connect Snowflake to ADLS:
This is one of the most important parts of the project.
We'll use a Snowflake **Storage Integration**.

## Grant Azure access
Now:
1. Open the AZURE_CONSENT_URL in your browser.
2. Sign in using an Azure account with the required administrative permissions.
3. Accept the permissions for the Snowflake application.
4. Go back to Azure Portal.
5. Open your storage account.
6. Navigate to Access Control (IAM).
7. Select Add role assignment.
8. Choose Storage Blob Data Reader.
9. Select the Snowflake application/service principal identified by AZURE_MULTI_TENANT_APP_NAME.
10. Assign the role.

## Analytics Layer:

**We'll create:**
1. FACT_ORDERS — transaction-level business table.
2. DIM_CUSTOMER — customer dimension.
3. DIM_PRODUCT — product dimension.
4. DIM_DATE — date dimension.
5. Sales summary tables.
6. Business KPIs using SQL.


## Dashboard planning for Power BI:

1. Sales Overview Dashboard
- Total order value
- Delivered revenue
- Total orders
- Average order value
- Daily sales trend

2. Product Performance Dashboard
- Top-selling products
- Category-wise revenue
- Units sold
- Product contribution

3. Customer and Location Dashboard
- Customer count
- City-wise sales
- Customer purchase frequency
- Revenue by location

4. Order Operations Dashboard
- Delivered orders
- Shipped orders
- Processing orders
- Cancellation rate


**"Initially, we implemented a full batch load from ADLS Gen2 into Snowflake. Then I enhanced the pipeline to support incremental ingestion. New daily CSV files arrive in ADLS, and Snowflake's COPY INTO loads the new files into the RAW layer. We capture source-file metadata for traceability. In the staging layer, we clean and deduplicate records. We use MERGE statements to perform insert and update operations in our dimension and fact tables. This prevents duplicate order records and allows us to reflect order-status changes without reloading the entire dataset."**

