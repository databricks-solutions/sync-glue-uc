# Notice

Copyright (2026) Databricks, Inc.

This software includes software developed at Databricks (https://www.databricks.com/) and its use is subject to the
included [LICENSE](LICENSE.md) file.

## Support

Databricks does not offer official support for Databricks Solutions and its repository.
For any issue with these assets, please open an issue on GitHub and the team will have a look on a best effort basis.

## Third-party dependencies

| Package | License | Used by |
|---|---|---|
| [boto3 / botocore](https://github.com/boto/boto3) | Apache-2.0 | Lambdas, Databricks jobs |
| [aws-lambda-powertools](https://github.com/aws-powertools/powertools-lambda-python) | MIT-0 | Executor and columns Lambdas (public AWS layer) |
| [databricks-sql-connector](https://github.com/databricks/databricks-sql-python) | Apache-2.0 | Executor Lambda |
| [databricks-sdk](https://github.com/databricks/databricks-sdk-py) | Apache-2.0 | Executor Lambda |
| [sqlglot](https://github.com/tobymao/sqlglot) | MIT | View SQL rewriting |
| [moto](https://github.com/getmoto/moto), [pytest](https://github.com/pytest-dev/pytest) | Apache-2.0, MIT | Tests only |
