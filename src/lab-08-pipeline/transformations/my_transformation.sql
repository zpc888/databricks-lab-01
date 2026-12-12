CREATE OR REFRESH STREAMING TABLE sdp_lab_1_bronze.employees_bronze_lab08
AS
SELECT 
  *,
  current_timestamp() AS ingestion_time,
  _metadata.file_name AS raw_file_name
FROM STREAM read_files(
  '/Volumes/learn_build_data_pipelines_sdp_pengcheng_zhou/sdp_lab_1_bronze/lab_files', --Add the path to your lab_files volume
  format => 'CSV',
  -- Explicit schema
  schema => '
    EmployeeID STRING,
    FirstName STRING,
    Country STRING,
    Department STRING,
    Salary DOUBLE,
    HireDate DATE,
    Operation STRING,
    ProcessDate DATE
  ',
  -- CSV parsing options
  header => 'true',
  inferSchema => 'false'
);

CREATE OR REFRESH STREAMING TABLE sdp_lab_2_silver.employees_silver_lab08 -- You will have to modify this to create a streaming table in the pipeline
(
    CONSTRAINT check_country EXPECT (Country IN ("US", "GR")),
    CONSTRAINT check_salary EXPECT (Salary > 0),
    CONSTRAINT check_null_id EXPECT (EmployeeID IS NOT NULL) ON VIOLATION DROP ROW
)
AS
SELECT
  EmployeeID,
  FirstName,
  upper(Country) AS Country,
  Department,
  Salary,
  HireDate,
  date_format(HireDate, 'MMMM') AS HireMonthName,
  year(HireDate) AS HireYear, 
  Operation
FROM STREAM sdp_lab_1_bronze.employees_bronze_lab08;  -- You will have to modify FROM clause to incrementally read in data

-- Employee by Country
CREATE OR REFRESH MATERIALIZED VIEW sdp_lab_3_gold.employees_by_country_gold_lab08 -- You will have to modify this to create a materialized view in the pipeline
AS
SELECT 
  Country,
  count(*) AS TotalEmployees,
  sum(Salary) AS TotalSalary
FROM sdp_lab_2_silver.employees_silver_lab08
GROUP BY Country;

-- Salary by Department
CREATE OR REFRESH MATERIALIZED VIEW sdp_lab_3_gold.salary_by_department_gold_lab08  -- You will have to modify this to create a materialized view in the pipeline
AS
SELECT
  Department,
  sum(Salary) AS TotalSalary
FROM sdp_lab_2_silver.employees_silver_lab08
GROUP BY Department;