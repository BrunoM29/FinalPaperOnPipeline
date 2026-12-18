

import glob
import os
import shutil
import sys
from collections import Counter
from tkinter import messagebox

import customtkinter as ctk
import mysql.connector
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from config_seguranca import (
    normalizar_cpf,
    obter_caminhos,
    obter_db_config,
    obter_salt_cpf,
    pseudonimizar_cpf,
)

os.environ["HADOOP_HOME"] = os.getenv("HADOOP_HOME", r"C:\hadoop")
os.environ["SPARK_LOCAL_IP"] = os.getenv("SPARK_LOCAL_IP", "127.0.0.1")
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

ctk.set_appearance_mode("dark")
ctk.set_default_color_theme("green")


def processar_bronze_para_silver() -> dict:
    
    caminhos = obter_caminhos()
    salt_cpf = obter_salt_cpf()
    metricas = {
        "bronze_produtos_arquivos": 0,
        "silver_produtos_validos": 0,
        "silver_produtos_descartados": 0,
        "bronze_compras_arquivos": 0,
        "silver_compras_validas": 0,
        "silver_compras_descartadas": 0,
    }

    spark = None
    try:
        spark = (
            SparkSession.builder.appName("PySpark_Pipeline_Unificado")
            .config("spark.driver.host", os.environ["SPARK_LOCAL_IP"])
            .config("spark.driver.bindAddress", os.environ["SPARK_LOCAL_IP"])
            .config("spark.sql.ansi.enabled", "false")
            .getOrCreate()
        )

        
        arquivos_prod = sorted(glob.glob(os.path.join(caminhos["bronze_produtos"], "*.txt")))
        metricas["bronze_produtos_arquivos"] = len(arquivos_prod)
        out_prod = caminhos["silver_produtos"]

        if not arquivos_prod:
            if os.path.exists(out_prod):
                shutil.rmtree(out_prod)
        else:
            
            df_raw_prod = spark.read.option("encoding", "UTF-8").text(arquivos_prod, wholetext=True)
            df_linhas_prod = df_raw_prod.select(
                F.regexp_extract(F.input_file_name(), r"([^\\/]+)(?=\.txt$)", 1).alias("id_produto"),
                F.split(F.regexp_replace(F.col("value"), r"\r\n", "\n"), "\n").alias("linhas"),
            )
            
            df_silver_prod = df_linhas_prod.select(
                F.col("id_produto"),
                F.trim(F.expr("get(linhas, 0)")).alias("nome_produto"),
                F.expr("try_cast(trim(get(linhas, 1)) as int)").alias("estoque"),
                F.expr("try_cast(trim(get(linhas, 2)) as double)").alias("preco"),
                F.current_timestamp().alias("data_processamento"),
            )
            df_valid_prod = df_silver_prod.filter(
                (F.col("nome_produto").isNotNull())
                & (F.col("nome_produto") != "")
                & (F.col("estoque").isNotNull())
                & (F.col("preco").isNotNull())
                & (F.col("preco") >= 0.0)
            )
            validos_p = df_valid_prod.count()
            metricas["silver_produtos_validos"] = validos_p
            metricas["silver_produtos_descartados"] = len(arquivos_prod) - validos_p

            if os.path.exists(out_prod):
                shutil.rmtree(out_prod)
            (
                df_valid_prod.coalesce(1)
                .write.mode("overwrite")
                .option("header", "true")
                .option("encoding", "UTF-8")
                .csv(out_prod)
            )

        
        arquivos_comp = sorted(glob.glob(os.path.join(caminhos["bronze_compras"], "*.txt")))
        metricas["bronze_compras_arquivos"] = len(arquivos_comp)
        out_comp = caminhos["silver_compras"]

        if not arquivos_comp:
            if os.path.exists(out_comp):
                shutil.rmtree(out_comp)
        else:
            df_raw_comp = spark.read.option("encoding", "UTF-8").text(arquivos_comp, wholetext=True)
            df_comp_base = df_raw_comp.select(
                F.regexp_extract(F.input_file_name(), r"purchase(\d+)", 1).alias("_raw_id"),
                F.regexp_replace(F.col("value"), r"\r\n", "\n").alias("texto"),
            ).select(
                F.expr("try_cast(_raw_id as int)").alias("id_compra"),
                F.col("texto"),
            )

            cpf_bruto = F.trim(F.regexp_extract(F.col("texto"), r"CPF:\s*([^\n]+)", 1))
            cpf_digitos = F.regexp_replace(cpf_bruto, r"\D", "")
            
            cpf_hash_col = (
                F.when(cpf_bruto.rlike(r"^[0-9a-fA-F]{64}$"), F.lower(cpf_bruto))
                .when(
                    cpf_digitos.rlike(r"^\d{11}$"),
                    F.sha2(F.concat(F.lit(salt_cpf), cpf_digitos), 256),
                )
                .otherwise(F.lit(None).cast("string"))
            )

            linhas_array = F.split(F.col("texto"), "\n")
            itens_limpos = F.expr(
                "filter(linhas_arr, x -> trim(x) != '' "
                "AND x NOT RLIKE '^(CPF:|Total:|Desconto:|Data:|Preco:|Preço:)')"
            )

            df_silver_comp = (
                df_comp_base.withColumn("linhas_arr", linhas_array)
                .withColumn("_raw_total", F.regexp_extract(F.col("texto"), r"Total:\s*([\d.]+)", 1))
                .withColumn("_raw_desconto", F.regexp_extract(F.col("texto"), r"Desconto:\s*([\d.]+)", 1))
                .select(
                    F.col("id_compra"),
                    cpf_hash_col.alias("cpf_hash"),
                    F.expr("try_cast(_raw_total as double)").alias("valor_total"),
                    F.expr("try_cast(_raw_desconto as double)").alias("valor_desconto"),
                    F.regexp_extract(F.col("texto"), r"Data:\s*([\d-]+\s[\d:]+)", 1).alias("data_compra"),
                    F.array_join(itens_limpos, "||").alias("produtos_comprados"),
                )
            )

            df_valid_comp = df_silver_comp.filter(
                (F.col("id_compra").isNotNull())
                & (F.col("valor_total").isNotNull())
                & (F.col("data_compra") != "")
                & (F.col("produtos_comprados") != "")
            )
            validos_c = df_valid_comp.count()
            metricas["silver_compras_validas"] = validos_c
            metricas["silver_compras_descartadas"] = len(arquivos_comp) - validos_c

            if os.path.exists(out_comp):
                shutil.rmtree(out_comp)
            (
                df_valid_comp.coalesce(1)
                .write.mode("overwrite")
                .option("header", "true")
                .option("encoding", "UTF-8")
                .csv(out_comp)
            )

        return metricas
    finally:
        if spark:
            spark.stop()


def importar_silver_para_sql() -> dict:
    """Carrega CSVs UTF-8 da Prata para o MySQL (Camada Ouro) de forma 100% idempotente."""
    caminhos = obter_caminhos()
    db_config = obter_db_config()
    metricas = {"gold_produtos_upsert": 0, "gold_pedidos_upsert": 0, "gold_itens_upsert": 0}

    conn = None
    cursor = None
    try:
        conn = mysql.connector.connect(**db_config)
        cursor = conn.cursor(buffered=True)

        
        csvs_prod = glob.glob(os.path.join(caminhos["silver_produtos"], "*.csv"))
        if csvs_prod:
            df_prod = pd.read_csv(csvs_prod[0], encoding="utf-8", dtype={"id_produto": str})
            sql_prod = """
                INSERT INTO Products (ProductCode, Name, Qtstock, Price)
                VALUES (%s, %s, %s, %s)
                ON DUPLICATE KEY UPDATE
                    Name = VALUES(Name),
                    Qtstock = VALUES(Qtstock),
                    Price = VALUES(Price)
            """
            for _, row in df_prod.iterrows():
                cursor.execute(
                    sql_prod,
                    (str(row["id_produto"]), str(row["nome_produto"]), int(row["estoque"]), float(row["preco"])),
                )
                metricas["gold_produtos_upsert"] += 1
            conn.commit()

        
        cursor.execute("SELECT ProductCode, Name, Price FROM Products")
        mapa_produtos = {nome: (cod, float(preco)) for cod, nome, preco in cursor.fetchall()}

        
        csvs_comp = glob.glob(os.path.join(caminhos["silver_compras"], "*.csv"))
        if csvs_comp:
            df_vendas = pd.read_csv(csvs_comp[0], encoding="utf-8", dtype={"cpf_hash": str})

            sql_customer = "INSERT IGNORE INTO Customers (CustomerNumber) VALUES (%s)"
            sql_order = """
                INSERT INTO Orders (OrderNumber, CustomerNumber, OrderDate, Discount)
                VALUES (%s, %s, %s, %s)
                ON DUPLICATE KEY UPDATE
                    CustomerNumber = VALUES(CustomerNumber),
                    OrderDate = VALUES(OrderDate),
                    Discount = VALUES(Discount)
            """
            sql_pay = """
                INSERT INTO Payments (CheckNumber, CustomerNumber, Amount)
                VALUES (%s, %s, %s)
                ON DUPLICATE KEY UPDATE
                    CustomerNumber = VALUES(CustomerNumber),
                    Amount = VALUES(Amount)
            """
            sql_det = """
                INSERT INTO Orderdetails (OrderNumber, ProductCode, Qtordered, PriceEach)
                VALUES (%s, %s, %s, %s)
                ON DUPLICATE KEY UPDATE
                    Qtordered = VALUES(Qtordered),
                    PriceEach = VALUES(PriceEach)
            """

            for _, row in df_vendas.iterrows():
                order_id = int(row["id_compra"])
                cpf_hash = None if pd.isna(row["cpf_hash"]) or str(row["cpf_hash"]).strip() == "" else str(row["cpf_hash"]).strip()
                desconto = 0.0 if pd.isna(row["valor_desconto"]) else float(row["valor_desconto"])
                total = float(row["valor_total"])
                data_venda = str(row["data_compra"]).strip()

                if cpf_hash is not None:
                    cursor.execute(sql_customer, (cpf_hash,))

                cursor.execute(sql_order, (order_id, cpf_hash, data_venda, desconto))
                cursor.execute(sql_pay, (order_id, cpf_hash, total))
                metricas["gold_pedidos_upsert"] += 1

                
                itens_brutos = [i.strip() for i in str(row["produtos_comprados"]).split("||") if i.strip()]
                contagem_itens = Counter(itens_brutos)
                for nome_item, qtd in contagem_itens.items():
                    info_prod = mapa_produtos.get(nome_item)
                    if info_prod:
                        p_code, p_price = info_prod
                        cursor.execute(sql_det, (order_id, p_code, int(qtd), p_price))
                        metricas["gold_itens_upsert"] += 1

            conn.commit()
        return metricas
    finally:
        if cursor:
            cursor.close()
        if conn and conn.is_connected():
            conn.close()


class DashboardBI(ctk.CTk):
    

    def __init__(self):
        super().__init__()
        self.title("DQL - Data Exhibit")
        self.geometry("1040x720")
        self.db_config = obter_db_config()
        self.caminhos = obter_caminhos()

        self.search_frame = ctk.CTkFrame(self)
        self.search_frame.pack(fill="x", padx=20, pady=10)

        self.entry_busca = ctk.CTkEntry(
            self.search_frame,
            placeholder_text="Digite CPF (11 dígitos), prefixo do hash ou Nº do Pedido...",
            width=360,
        )
        self.entry_busca.pack(side="left", padx=10, pady=10)

        self.var_somente_identificados = ctk.BooleanVar(value=False)
        self.chk_identificados = ctk.CTkCheckBox(
            self.search_frame,
            text="Somente clientes identificados (CPF)",
            variable=self.var_somente_identificados,
            command=self.carregar_tudo,
        )
        self.chk_identificados.pack(side="left", padx=8)

        self.btn_search = ctk.CTkButton(self.search_frame, text="Filtrar", width=90, command=self.carregar_tudo)
        self.btn_search.pack(side="left", padx=5)

        self.btn_clear = ctk.CTkButton(
            self.search_frame, text="Limpar", width=80, fg_color="gray", command=self.limpar_busca
        )
        self.btn_clear.pack(side="left", padx=5)

        self.btn_delete = ctk.CTkButton(
            self.search_frame,
            text="Excluir Pedido",
            fg_color="#b3261e",
            hover_color="#8c1d18",
            command=self.excluir_pedido,
        )
        self.btn_delete.pack(side="right", padx=10)

        self.tabview = ctk.CTkTabview(self, width=990, height=560)
        self.tabview.pack(padx=20, pady=10, fill="both", expand=True)

        self.tabview.add("Produtos")
        self.tabview.add("Vendas")
        self.tabview.add("Detalhes")

        self.txt_prod = self.criar_textbox(self.tabview.tab("Produtos"))
        self.txt_vendas = self.criar_textbox(self.tabview.tab("Vendas"))
        self.txt_detalhes = self.criar_textbox(self.tabview.tab("Detalhes"))

    def criar_textbox(self, master):
        txt = ctk.CTkTextbox(master, font=("Consolas", 13), width=940, height=480)
        txt.pack(padx=10, pady=10, fill="both", expand=True)
        return txt

    def limpar_busca(self):
        self.entry_busca.delete(0, "end")
        self.var_somente_identificados.set(False)
        self.carregar_tudo()

    def excluir_pedido(self):
        pedido_id = self.entry_busca.get().strip()
        if not pedido_id.isdigit():
            messagebox.showwarning("Aviso", "Informe um número de pedido válido (apenas dígitos) para excluir.")
            return

        confirmar = messagebox.askyesno(
            "Confirmar Exclusão",
            f"Deseja remover permanentemente o Pedido nº {pedido_id} nas 3 camadas (Ouro, Prata e Bronze)?",
        )
        if not confirmar:
            return

        conn = None
        cursor = None
        try:
            conn = mysql.connector.connect(**self.db_config)
            cursor = conn.cursor(buffered=True)

            pedido_int = int(pedido_id)
            cursor.execute("DELETE FROM Orderdetails WHERE OrderNumber = %s", (pedido_int,))
            cursor.execute("DELETE FROM Payments WHERE CheckNumber = %s", (pedido_int,))
            cursor.execute("DELETE FROM Orders WHERE OrderNumber = %s", (pedido_int,))
            conn.commit()
            removido_banco = cursor.rowcount > 0

            
            arquivos_removidos = []
            for ext in (".txt", ".pdf"):
                caminho_arq = os.path.join(self.caminhos["bronze_compras"], f"purchase{pedido_int}{ext}")
                if os.path.exists(caminho_arq):
                    os.remove(caminho_arq)
                    arquivos_removidos.append(f"purchase{pedido_int}{ext}")

            
            csvs_silver = glob.glob(os.path.join(self.caminhos["silver_compras"], "*.csv"))
            if csvs_silver:
                caminho_csv = csvs_silver[0]
                df_silver = pd.read_csv(caminho_csv, encoding="utf-8")
                df_silver = df_silver[df_silver["id_compra"].astype(str) != str(pedido_int)]
                df_silver.to_csv(caminho_csv, index=False, encoding="utf-8")

            if removido_banco or arquivos_removidos:
                msg = f"Pedido nº {pedido_int} removido com sucesso."
                if arquivos_removidos:
                    msg += f"\nArquivos removidos: {', '.join(arquivos_removidos)}"
                messagebox.showinfo("Sucesso", msg)
                self.limpar_busca()
            else:
                messagebox.showinfo("Aviso", f"Nenhum registro encontrado para o pedido nº {pedido_int}.")
        except Exception as exc:
            messagebox.showerror("Erro", f"Erro ao excluir pedido: {exc}")
        finally:
            if cursor:
                cursor.close()
            if conn and conn.is_connected():
                conn.close()

    def carregar_tudo(self):
        termo = self.entry_busca.get().strip()
        somente_identificados = self.var_somente_identificados.get()

        conn = None
        cursor = None
        try:
            conn = mysql.connector.connect(**self.db_config)
            cursor = conn.cursor(buffered=True)

            
            self.txt_prod.delete("0.0", "end")
            cursor.execute("SELECT ProductCode, Name, Qtstock, CAST(Price AS CHAR) FROM Products ORDER BY ProductCode")
            for cod, nome, estoque, preco in cursor.fetchall():
                self.txt_prod.insert(
                    "end", f"Código: {cod:<14} | Produto: {nome:<28} | Estoque: {estoque:<5} | Preço: R$ {preco}\n"
                )

            
            self.txt_vendas.delete("0.0", "end")
            join_clientes = "INNER JOIN" if somente_identificados else "LEFT JOIN"
            sql_vendas = f"""
                SELECT
                    o.OrderNumber,
                    DATE_FORMAT(o.OrderDate, '%d/%m/%Y %H:%i'),
                    COALESCE(c.CustomerNumber, 'Anonimo'),
                    CAST(COALESCE(p.Amount, 0) AS CHAR)
                FROM Orders o
                {join_clientes} Customers c ON o.CustomerNumber = c.CustomerNumber
                LEFT JOIN Payments p ON p.CheckNumber = o.OrderNumber
            """
            params_vendas = []
            if termo:
                cpf_limpo = normalizar_cpf(termo)
                if cpf_limpo:
                    cpf_hash_busca = pseudonimizar_cpf(cpf_limpo)
                    sql_vendas += " WHERE c.CustomerNumber = %s"
                    params_vendas.append(cpf_hash_busca)
                elif termo.isdigit():
                    sql_vendas += " WHERE o.OrderNumber = %s OR c.CustomerNumber LIKE %s"
                    params_vendas.extend([int(termo), f"{termo}%"])
                else:
                    sql_vendas += " WHERE c.CustomerNumber LIKE %s"
                    params_vendas.append(f"%{termo}%")

            sql_vendas += " ORDER BY o.OrderNumber DESC"
            cursor.execute(sql_vendas, tuple(params_vendas))
            for n_pedido, data, cliente_id, total in cursor.fetchall():
                id_exibicao = f"{cliente_id[:12]}..." if len(cliente_id) == 64 else cliente_id
                self.txt_vendas.insert(
                    "end", f"Pedido: {n_pedido:<6} | Data: {data} | Cliente (Hash): {id_exibicao:<16} | Total: R$ {total}\n"
                )

            
            self.txt_detalhes.delete("0.0", "end")
            sql_detalhes = """
                SELECT OrderNumber, ProductCode, Qtordered, CAST(PriceEach AS CHAR)
                FROM Orderdetails
            """
            params_det = []
            if termo and termo.isdigit():
                sql_detalhes += " WHERE OrderNumber = %s"
                params_det.append(int(termo))
            sql_detalhes += " ORDER BY OrderNumber DESC, ProductCode ASC"

            cursor.execute(sql_detalhes, tuple(params_det))
            for pedido, prod, qtd, preco in cursor.fetchall():
                self.txt_detalhes.insert(
                    "end", f"Pedido: {pedido:<6} | Código Prod: {prod:<14} | Qtd: {qtd:<4} | Preço Unit: R$ {preco}\n"
                )

        except Exception as exc:
            messagebox.showerror("Erro", f"Erro ao consultar Camada Ouro: {exc}")
        finally:
            if cursor:
                cursor.close()
            if conn and conn.is_connected():
                conn.close()


if __name__ == "__main__":
    processar_bronze_para_silver()
    importar_silver_para_sql()
    app = DashboardBI()
    app.carregar_tudo()
    app.mainloop()
