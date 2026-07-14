from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Optional
import re

import boto3
import awswrangler as wr

from .parquet_manager import ParquetManager


_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


@dataclass(frozen=True)
class AthenaHelperResponse:
    """
    Respuesta normalizada para ejecuciones de Athena hechas vía awswrangler.

    Attributes
    ----------
    data_scanned_mb:
        Megabytes escaneados por Athena.
    execution_time_seconds:
        Tiempo total de ejecución reportado por Athena.
    rows:
        Número de renglones afectados o generados, cuando Athena lo reporta.
    state:
        Estado de ejecución: SUCCEEDED, FAILED, CANCELLED, etc.
    original:
        Objeto original devuelto por awswrangler, o un dict compuesto cuando
        hubo más de una operación, por ejemplo DROP + CTAS.
    """

    data_scanned_mb: Optional[float]
    execution_time_seconds: Optional[float]
    rows: Optional[int]
    state: Optional[str]
    original: Any
    return_limit: Optional[int] = None
    more_than_return_limit: bool = False

    def get(self) -> Any:
        """Devuelve el objeto original de awswrangler."""
        return self.original

    def __str__(self) -> str:
        parts = []

        if self.data_scanned_mb is not None:
            parts.append(f"{self.data_scanned_mb:.2f} MB")

        if self.execution_time_seconds is not None:
            parts.append(f"{self.execution_time_seconds:.2f} s")

        if self.rows is not None:
            if self.more_than_return_limit and self.return_limit is not None:
                parts.append(f"More than {self.return_limit} returned")
            else:
                parts.append(f"{self.rows} rows")

        if self.state:
            parts.append(self.state)

        return " | ".join(parts) if parts else str(self.original)


class AthenaHelper:
    """
    Helper para estandarizar llamadas frecuentes a AWS Athena vía awswrangler.

    Parameters
    ----------
    database:
        Base de datos principal donde viven las tablas históricas/particionadas.
    tmp_database:
        Base de datos temporal donde se crean tablas CTAS reemplazables.
    workgroup:
        Workgroup de Athena. Por defecto: sandbox.
    wait:
        Si True, espera a que termine la ejecución para obtener métricas.
    storage_format:
        Formato de almacenamiento para CTAS. Por defecto: PARQUET.
    s3_output:
        Bucket/prefix de resultados de Athena. Puede ser None si el workgroup
        ya lo define.
    boto3_session:
        Sesión boto3 opcional.
    catalog_id:
        Catalog ID opcional. Se usa en ParquetManager.
    data_source:
        Data source/catalog opcional para Athena.
    """

    def __init__(
        self,
        database: str,
        tmp_database: str,
        workgroup: str = "sandbox",
        wait: bool = True,
        storage_format: str = "PARQUET",
        s3_output: Optional[str] = None,
        boto3_session: Optional[boto3.Session] = None,
        catalog_id: Optional[str] = None,
        data_source: Optional[str] = None,
        athena_query_wait_polling_delay: float = 1.0,
        return_limit: int = 2000,
    ) -> None:
        self.database = database
        self.tmp_database = tmp_database
        self.workgroup = workgroup
        self.wait = wait
        self.storage_format = storage_format
        self.s3_output = s3_output
        self.boto3_session = boto3_session
        self.catalog_id = catalog_id
        self.data_source = data_source
        self.athena_query_wait_polling_delay = athena_query_wait_polling_delay
        self.return_limit = return_limit

    def create_tmp_table_as(
        self,
        sql: str,
        ctas_table: str,
        params: dict | None = None,
        paramstyle: str = "named",
        **kwargs: Any,
    ) -> AthenaHelperResponse:
        """
        Crea una tabla CTAS temporal sin especificar explícitamente el path S3
        del parquet.
        """

        return self._create_ctas(
            sql=sql,
            ctas_table=ctas_table,
            database=kwargs.pop("database", self.database),
            ctas_database=kwargs.pop("ctas_database", self.tmp_database),
            s3_output=kwargs.pop("s3_output", None),
            params=params,
            paramstyle=paramstyle,
            **kwargs,
        )

    def replace_tmp_table_as(
        self,
        sql: str,
        ctas_table: str,
        params: dict | None = None,
        paramstyle: str = "named",
        **kwargs: Any,
    ) -> AthenaHelperResponse:
        """
        Borra la tabla temporal si existe y la vuelve a crear sin especificar
        explícitamente el path S3 del parquet.
        """

        ctas_database = kwargs.pop("ctas_database", self.tmp_database)
        database = kwargs.pop("database", self.database)

        drop_response = self._drop_table_if_exists(
            table=ctas_table,
            database=ctas_database,
        )

        create_response = self._create_ctas(
            sql=sql,
            ctas_table=ctas_table,
            database=database,
            ctas_database=ctas_database,
            s3_output=kwargs.pop("s3_output", None),
            params=params,
            paramstyle=paramstyle,
            **kwargs,
        )

        return self._merge_originals(
            response=create_response,
            original={
                "drop": drop_response.get(),
                "create": create_response.get(),
            },
        )

    def create_table_as(
        self,
        sql: str,
        ctas_table: str,
        s3_output: str,
        params: dict | None = None,
        paramstyle: str = "named",
        **kwargs: Any,
    ) -> AthenaHelperResponse:
        """
        Crea una tabla CTAS especificando explícitamente el path S3 del parquet.
        """

        return self._create_ctas(
            sql=sql,
            ctas_table=ctas_table,
            database=kwargs.pop("database", self.database),
            ctas_database=kwargs.pop("ctas_database", self.database),
            s3_output=s3_output,
            params=params,
            paramstyle=paramstyle,
            **kwargs,
        )

    def replace_table_as(
        self,
        sql: str,
        ctas_table: str,
        s3_output: str,
        params: dict | None = None,
        paramstyle: str = "named",
        **kwargs: Any,
    ) -> AthenaHelperResponse:
        """
        Borra la tabla si existe y la vuelve a crear especificando el path S3
        del parquet.
        """

        ctas_database = kwargs.pop("ctas_database", self.database)
        database = kwargs.pop("database", self.database)

        drop_response = self._drop_table_if_exists(
            table=ctas_table,
            database=ctas_database,
        )

        create_response = self._create_ctas(
            sql=sql,
            ctas_table=ctas_table,
            database=database,
            ctas_database=ctas_database,
            s3_output=s3_output,
            params=params,
            paramstyle=paramstyle,
            **kwargs,
        )

        return self._merge_originals(
            response=create_response,
            original={
                "drop": drop_response.get(),
                "create": create_response.get(),
            },
        )

    def insert_into_table(
        self,
        insert_sql: str,
        insert_table: str,
        params: dict | None = None,
        paramstyle: str = "named",
        **kwargs: Any,
    ) -> AthenaHelperResponse:
        """
        Inserta el resultado de insert_sql en insert_table.
        """

        database = kwargs.pop("database", self.database)

        sql = self._build_insert_sql(
            insert_sql=insert_sql,
            insert_table=insert_table,
            database=database,
        )

        return self._start_query(
            sql=sql,
            database=database,
            s3_output=kwargs.pop("s3_output", self.s3_output),
            params=params,
            paramstyle=paramstyle,
            **kwargs,
        )

    def overwrite_table_partition(
        self,
        insert_sql: str,
        insert_table: str,
        target_partition: str | dict[str, str] | list[str],
        params: dict | None = None,
        paramstyle: str = "named",
        **kwargs: Any,
    ) -> AthenaHelperResponse:
        """
        Borra físicamente la partición indicada usando ParquetManager y luego
        inserta el resultado de insert_sql en insert_table.
        """

        database = kwargs.pop("database", self.database)
        dry_run_delete = kwargs.pop("dry_run_delete", False)

        pm = ParquetManager(
            database=database,
            catalog_id=self.catalog_id,
            boto3_session=self.boto3_session,
        )

        deleted_partitions = pm.delete_table_data(
            table=insert_table,
            partitions=target_partition,
            database=database,
            dry_run=dry_run_delete,
        )

        insert_response = self.insert_into_table(
            insert_sql=insert_sql,
            insert_table=insert_table,
            database=database,
            params=params,
            paramstyle=paramstyle,
            **kwargs,
        )

        return self._merge_originals(
            response=insert_response,
            original={
                "deleted_partitions": deleted_partitions,
                "insert": insert_response.get(),
            },
        )

    def sql(
        self,
        sql: str,
        return_limit: Optional[int] = None,
        **kwargs: Any,
    ) -> tuple[Any, AthenaHelperResponse]:
        """
        Ejecuta una consulta SQL en Athena y regresa:

            (dataframe, AthenaHelperResponse)

        Si la consulta no trae LIMIT, se agrega LIMIT return_limit + 1.
        Esto permite detectar si había más resultados que el límite deseado.
        """

        effective_limit = self.return_limit if return_limit is None else return_limit
        sql_to_execute = self._ensure_limit(sql, effective_limit + 1)

        df = wr.athena.read_sql_query(
            sql=sql_to_execute,
            database=kwargs.pop("database", self.database),
            s3_output=kwargs.pop("s3_output", self.s3_output),
            workgroup=kwargs.pop("workgroup", self.workgroup),
            boto3_session=kwargs.pop("boto3_session", self.boto3_session),
            data_source=kwargs.pop("data_source", self.data_source),
            params=kwargs.pop("params", None),
            paramstyle=kwargs.pop("paramstyle", "named"),
            athena_query_wait_polling_delay=kwargs.pop(
                "athena_query_wait_polling_delay",
                self.athena_query_wait_polling_delay,
            ),
            **kwargs,
        )

        rows = len(df)
        more_than_return_limit = rows > effective_limit

        if more_than_return_limit:
            df = df.head(effective_limit)

        response = AthenaHelperResponse(
            data_scanned_mb=None,
            execution_time_seconds=None,
            rows=rows,
            state="SUCCEEDED",
            original=getattr(df, "query_metadata", None),
            return_limit=effective_limit,
            more_than_return_limit=more_than_return_limit,
        )

        response = self._response_from_original_with_fallback(
            original=getattr(df, "query_metadata", None),
            rows=rows,
            return_limit=effective_limit,
            more_than_return_limit=more_than_return_limit,
        )

        return df, response

    def _create_ctas(
        self,
        sql: str,
        ctas_table: str,
        database: str,
        ctas_database: str,
        s3_output: Optional[str],
        params: dict[str, Any] | None = None,
        paramstyle: str = "named",
        **kwargs: Any,
    ) -> AthenaHelperResponse:
        self._validate_identifier(ctas_table, "ctas_table")
        self._validate_identifier(database, "database")
        self._validate_identifier(ctas_database, "ctas_database")

        result = wr.athena.create_ctas_table(
            sql=sql,
            database=database,
            ctas_table=ctas_table,
            ctas_database=ctas_database,
            s3_output=s3_output,
            storage_format=kwargs.pop("storage_format", self.storage_format),
            workgroup=kwargs.pop("workgroup", self.workgroup),
            wait=kwargs.pop("wait", self.wait),
            boto3_session=kwargs.pop("boto3_session", self.boto3_session),
            data_source=kwargs.pop("data_source", self.data_source),
            athena_query_wait_polling_delay=kwargs.pop(
                "athena_query_wait_polling_delay",
                self.athena_query_wait_polling_delay,
            ),
            params=params,
            paramstyle=paramstyle,
            **kwargs,
        )

        return self._response_from_original(result)

    def _drop_table_if_exists(
        self,
        table: str,
        database: str,
    ) -> AthenaHelperResponse:
        self._validate_identifier(table, "table")
        self._validate_identifier(database, "database")

        result = wr.catalog.delete_table_if_exists(
            database=database,
            table=table,
            catalog_id=self.catalog_id,
            boto3_session=self.boto3_session,
        )

        return AthenaHelperResponse(
            data_scanned_mb=0.0,
            execution_time_seconds=None,
            rows=None,
            state="SUCCEEDED" if result else "NOT_FOUND",
            original=result,
        )

    def _start_query(
        self,
        sql: str,
        database: str,
        s3_output: Optional[str] = None,
        params: dict[str, Any] | None = None,
        paramstyle: str = "named",
        **kwargs: Any,
    ) -> AthenaHelperResponse:
        self._validate_identifier(database, "database")

        result = wr.athena.start_query_execution(
            sql=sql,
            database=database,
            s3_output=s3_output,
            workgroup=kwargs.pop("workgroup", self.workgroup),
            wait=kwargs.pop("wait", self.wait),
            boto3_session=kwargs.pop("boto3_session", self.boto3_session),
            data_source=kwargs.pop("data_source", self.data_source),
            athena_query_wait_polling_delay=kwargs.pop(
                "athena_query_wait_polling_delay",
                self.athena_query_wait_polling_delay,
            ),
            params=params,
            paramstyle=paramstyle,
            **kwargs,
        )

        response = self._response_from_original(result)

        if response.rows is None:
            query_execution_id = self._extract_query_execution_id(result)
            rows = self._try_get_update_count(query_execution_id)
            if rows is not None:
                response = AthenaHelperResponse(
                    data_scanned_mb=response.data_scanned_mb,
                    execution_time_seconds=response.execution_time_seconds,
                    rows=rows,
                    state=response.state,
                    original=response.original,
                )

        return response

    def _build_insert_sql(
        self,
        insert_sql: str,
        insert_table: str,
        database: str,
    ) -> str:
        clean_sql = insert_sql.strip()

        if clean_sql.lower().startswith("insert "):
            return clean_sql

        table_ref = self._table_reference(insert_table, database)

        return f"INSERT INTO {table_ref}\n{clean_sql}"

    def _table_reference(self, table: str, database: str) -> str:
        clean_table = table.replace("`", "").strip()

        if "." in clean_table:
            db, tbl = clean_table.split(".", 1)
            self._validate_identifier(db, "database")
            self._validate_identifier(tbl, "table")
            return f"{db}.{tbl}"

        self._validate_identifier(clean_table, "table")
        self._validate_identifier(database, "database")

        return f"{database}.{clean_table}"

    def _response_from_original(self, original: Any) -> AthenaHelperResponse:
        query_execution = self._extract_query_execution(original)

        statistics = query_execution.get("Statistics", {}) if query_execution else {}
        status = query_execution.get("Status", {}) if query_execution else {}

        scanned_bytes = statistics.get("DataScannedInBytes")
        execution_ms = statistics.get("TotalExecutionTimeInMillis")

        data_scanned_mb = (
            scanned_bytes / 1024 / 1024
            if isinstance(scanned_bytes, int | float)
            else None
        )

        execution_time_seconds = (
            execution_ms / 1000
            if isinstance(execution_ms, int | float)
            else None
        )

        state = status.get("State")

        rows = (
            query_execution.get("ResultConfiguration", {})
            .get("UpdateCount")
            if query_execution
            else None
        )

        return AthenaHelperResponse(
            data_scanned_mb=data_scanned_mb,
            execution_time_seconds=execution_time_seconds,
            rows=rows,
            state=state,
            original=original,
        )

    def _extract_query_execution(self, original: Any) -> dict[str, Any]:
        """
        Soporta respuestas de:
        - wr.athena.start_query_execution(wait=True)
        - wr.athena.create_ctas_table(wait=True)
        - objetos _QueryMetadata dentro de la respuesta CTAS
        """

        if not isinstance(original, dict):
            return {}

        if "QueryExecution" in original:
            return original["QueryExecution"]

        for value in original.values():
            raw_payload = getattr(value, "raw_payload", None)

            if isinstance(raw_payload, dict):
                if "QueryExecution" in raw_payload:
                    return raw_payload["QueryExecution"]

                if "Status" in raw_payload and "Statistics" in raw_payload:
                    return raw_payload

        if "Status" in original and "Statistics" in original:
            return original

        return {}

    def _extract_query_execution_id(self, original: Any) -> Optional[str]:
        if isinstance(original, str):
            return original

        if not isinstance(original, dict):
            return None

        query_execution = self._extract_query_execution(original)

        if query_execution:
            return query_execution.get("QueryExecutionId")

        for key in ("QueryExecutionId", "query_execution_id", "ctas_query_id"):
            if key in original:
                return original[key]

        for value in original.values():
            execution_id = getattr(value, "execution_id", None)
            if execution_id:
                return execution_id

        return None

    def _try_get_update_count(
        self,
        query_execution_id: Optional[str],
    ) -> Optional[int]:
        """
        Athena reporta UpdateCount para algunas operaciones DML/DDL.
        Si no está disponible, se regresa None sin romper la ejecución.
        """

        if not query_execution_id:
            return None

        try:
            session = self.boto3_session or boto3.Session()
            client = session.client("athena")
            result = client.get_query_results(
                QueryExecutionId=query_execution_id,
                MaxResults=1,
            )
            update_count = result.get("UpdateCount")
            return int(update_count) if update_count is not None else None
        except Exception:
            return None

    def _merge_originals(
        self,
        response: AthenaHelperResponse,
        original: Any,
    ) -> AthenaHelperResponse:
        return AthenaHelperResponse(
            data_scanned_mb=response.data_scanned_mb,
            execution_time_seconds=response.execution_time_seconds,
            rows=response.rows,
            state=response.state,
            original=original,
        )

    def _validate_identifier(self, value: str, name: str) -> None:
        if not _IDENTIFIER_RE.fullmatch(value):
            raise ValueError(
                f"{name} inválido: {value!r}. "
                "Usa nombres tipo Athena sin backticks: letras, números y guion bajo; "
                "debe iniciar con letra o guion bajo."
            )
        
    def _ensure_limit(self, sql: str, limit: int) -> str:
        clean_sql = sql.strip().rstrip(";")

        if self._has_limit_clause(clean_sql):
            return clean_sql

        return f"{clean_sql}\nLIMIT {limit}"


    def _has_limit_clause(self, sql: str) -> bool:
        """
        Detecta LIMIT al final de la consulta, ignorando espacios y punto y coma.

        Nota: esto cubre el caso normal:
            SELECT * FROM tabla LIMIT 10

        No intenta parsear SQL completo con subqueries complejas.
        """
        return bool(
            re.search(
                r"\blimit\s+\d+\s*$",
                sql.strip().rstrip(";"),
                flags=re.IGNORECASE,
            )
        )


    def _response_from_original_with_fallback(
        self,
        original: Any,
        rows: Optional[int],
        return_limit: Optional[int],
        more_than_return_limit: bool,
    ) -> AthenaHelperResponse:
        base_response = self._response_from_original(original)

        return AthenaHelperResponse(
            data_scanned_mb=base_response.data_scanned_mb,
            execution_time_seconds=base_response.execution_time_seconds,
            rows=rows if rows is not None else base_response.rows,
            state=base_response.state or "SUCCEEDED",
            original=original,
            return_limit=return_limit,
            more_than_return_limit=more_than_return_limit,
        )