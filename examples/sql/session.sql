CREATE TEMPORARY VIEW demo AS
SELECT
    'one;two' AS label,
    42 AS answer;

-- Semicolons here do not split the script ;
SELECT
    label,
    answer
FROM demo;
