"""SQLObject 包初始化：集中登记本库的 ORM 模型，保证 metadata 完整。

`Service.GrpcModule.GrpcSrc.SQLObject.models` 由 sqlacodegen 生成，
新增表放在独立模块（如 `report_models`）并在本文件导入，
这样 `create_database.py` / alembic 的 `Base.metadata` 才能看到它。
"""

from Service.GrpcModule.GrpcSrc.SQLObject import report_models  # noqa: F401
