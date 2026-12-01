import asyncio
import logging
import pg8000.dbapi as pg8000


class DB_TableAgent:
    def __init__(self, db_config: dict):
        self.db_config = db_config

    def _get_connection(self):
        return pg8000.connect(
            host=self.db_config["host"],
            port=self.db_config.get("port", 5432),
            user=self.db_config["user"],
            password=self.db_config["password"],
            database=self.db_config["database"],
        )

    async def create_table(self, table_name: str, schema: dict):
        await asyncio.to_thread(
            self._create_table_sync,
            table_name,
            schema,
        )

    def _create_table_sync(self, table_name: str, schema: dict):
        columns = ", ".join(
            f"{col} {dtype}"
            for col, dtype in schema.items()
        )

        query = f"""
        CREATE TABLE IF NOT EXISTS {table_name}
        (
            {columns}
        );
        """

        conn = self._get_connection()

        try:
            cursor = conn.cursor()
            cursor.execute(query)
            conn.commit()

            logging.info(
                f"Table '{table_name}' created or already exists"
            )
        finally:
            conn.close()

    async def delete_table(self, table_name: str):
        await asyncio.to_thread(
            self._delete_table_sync,
            table_name,
        )

    def _delete_table_sync(self, table_name: str):
        query = f"""
        DROP TABLE IF EXISTS {table_name};
        """

        conn = self._get_connection()

        try:
            cursor = conn.cursor()
            cursor.execute(query)
            conn.commit()

            logging.info(f"Table '{table_name}' deleted")
        finally:
            conn.close()

    async def display_data(self, table_name: str, limit: int = 100):
        await asyncio.to_thread(
            self._display_data_sync,
            table_name,
            limit,
        )

    def _display_data_sync(self, table_name: str, limit: int):
        query = f"""
        SELECT *
        FROM {table_name}
        LIMIT %s
        """

        conn = self._get_connection()

        try:
            cursor = conn.cursor()
            cursor.execute(query, (limit,))

            columns = [desc[0] for desc in cursor.description]
            rows = cursor.fetchall()

            # for row in rows:
            #     print(dict(zip(columns, row)))

        finally:
            conn.close()

    async def insert_bulk(
        self,
        data_list: list,
        partnumber: str,
        allowed_fields,
        schema,
        model,
        table_name,
    ):
        return await asyncio.to_thread(
            self._insert_bulk_sync,
            data_list,
            partnumber,
            allowed_fields,
            schema,
            model,
            table_name,
        )

    def _insert_bulk_sync(
        self,
        data_list: list,
        partnumber: str,
        allowed_fields,
        schema,
        model,
        table_name,
    ):
        if not data_list:
            logging.warning("No data received for bulk insert")
            return 0

        columns = list(allowed_fields)
        values = []
        new_columns = []
        conflict_column = ""

        for col in columns:
            if "PRIMARY KEY" in schema.get(col, "").upper():
                conflict_column = col

            if "SERIAL" not in schema.get(col, "").upper():
                new_columns.append(col)

        for raw_data in data_list:
            validated = model(**raw_data).model_dump()

            row = []

            for col in new_columns:
                val = validated.get(col, "")

                if val is None:
                    dtype = schema.get(col, "").upper()

                    if "NUMERIC" in dtype or "INT" in dtype:
                        val = None
                    else:
                        val = ""

                row.append(val)

            values.append(tuple(row))

        placeholders = ", ".join(["%s"] * len(new_columns))

        query = f"""
        INSERT INTO {table_name}
        ({", ".join(new_columns)})
        VALUES ({placeholders})
        """

        if conflict_column:
            query += f"""
            ON CONFLICT ({conflict_column})
            DO NOTHING
            """

        conn = self._get_connection()

        try:
            cursor = conn.cursor()

            # executemany is supported by pg8000
            cursor.executemany(query, values)

            conn.commit()

            logging.info(
                f"{partnumber} | Inserted {len(values)} rows into {table_name}"
            )

            return len(values)

        finally:
            conn.close()

    async def close(self):
        """
        No-op because connections are opened and closed per operation.
        Kept only for compatibility with existing code.
        """
        pass