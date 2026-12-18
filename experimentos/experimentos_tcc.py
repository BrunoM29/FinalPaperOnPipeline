"""
Uso:
    python experimentos_tcc.py --modo local       # Execução autocontida (Python/Regex + SQLite)
    python experimentos_tcc.py --modo producao    # Execução com PySpark + MySQL reais
"""

import argparse
import csv
import glob
import hashlib
import json
import os
import re
import shutil
import sqlite3
import tempfile
import time
from collections import Counter
from datetime import datetime, timedelta

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.dates as mdates
import numpy as np
import pandas as pd
from sklearn.linear_model import LinearRegression
from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score

# Parametros
RANDOM_SEED = 42
N_DIAS_PRINCIPAL = 90
N_DIAS_TESTE_PRINCIPAL = 15
DATA_INICIO = datetime(2026, 1, 1)
LAMBDA_BASE = 18.0          # Média base de vendas/dia no dia t=0
TENDENCIA_LAMBDA = 0.15     # Incremento linear diário na taxa Poisson
FATOR_FIM_DE_SEMANA = 1.18  # +18% às sextas e sábados
LAMBDA_ITENS_EXTRA = 2.2    # K = min(10, 1 + Poisson(2.2)) itens por venda
PROB_DESCONTO = 0.15        # 15% das vendas possuem desconto (5% a 10%)
PROB_CPF_INFORMADO = 0.60   # 60% identificadas, 40% anônimas (CPF nulo)
N_CLIENTES_BASE = 350
SALT_EXPERIMENTO = os.getenv("CPF_HASH_SALT", "salt-experimental-tcc-unicarioca-2026")

# Dicionário original (para comparação)
TRADUCOES_BR_LEGADO = {
    "Preo": "Preco",
    "Picolc": "Picole",
    "cgua": "Agua",
    "gcs": "gas",
}

# Catálogo realista 
CATALOGO_PRODUTOS = [
    ("7891000100011", "Água Mineral com Gás 500ml", 180, 3.50),
    ("7891000100028", "Picolé de Limão", 120, 4.00),
    ("7891000100035", "Açúcar Cristal 1kg", 95, 5.80),
    ("7891000100042", "Café Torrado e Moído 500g", 70, 18.90),
    ("7891000100059", "Pão de Queijo Congelado 400g", 60, 14.50),
    ("7891000100066", "Maçã Gala 1kg", 85, 9.90),
    ("7891000100073", "Sabão em Pó 1kg", 50, 13.40),
    ("7891000100080", "Feijão Carioca 1kg", 110, 8.70),
    ("7891000100097", "Açaí Polpa 500g", 45, 16.50),
    ("7891000100103", "Requeijão Cremoso 200g", 75, 8.90),
    ("7891000100110", "Macarrão Espaguete 500g", 130, 4.90),
    ("7891000100127", "Óleo de Soja 900ml", 100, 7.60),
    ("7891000100134", "Guaraná Lata 350ml", 200, 4.50),
    ("7891000100141", "Suco de Maracujá 1L", 65, 9.20),
    ("7891000100158", "Pêssego em Calda 450g", 40, 12.80),
    ("7891000100165", "Linguiça Toscana 1kg", 55, 24.90),
    ("7891000100172", "Manteiga com Sal 200g", 80, 11.50),
    ("7891000100189", "Farinha de Mandioca 1kg", 90, 7.40),
    ("7891000100196", "Molho de Tomate Manjericão", 140, 3.80),
    ("7891000100202", "Achocolatado em Pó 400g", 85, 9.50),
    ("7891000100219", "Biscoito Maizena 200g", 150, 4.20),
    ("7891000100226", "Sabonete Hidratante 90g", 160, 3.30),
    ("7891000100233", "Leite Integral 1L", 220, 5.40),
    ("7891000100240", "Arroz Branco Tipo 1 1kg", 135, 6.90),
    ("7891000100257", "Sal Refinado 1kg", 110, 2.80),
    ("7891000100264", "Detergente Neutro 500ml", 145, 2.90),
    ("7891000100271", "Cebola Nacional 1kg", 95, 6.20),
    ("7891000100288", "Mamão Papaya Unidade", 60, 7.50),
    ("7891000100295", "Limão Taiti 1kg", 80, 5.90),
    ("7891000100301", "Pão Francês 500g", 100, 8.20),
]


def pseudonimizar_cpf_local(cpf_bruto: str, salt: str) -> str | None:
    if not cpf_bruto:
        return None
    digitos = re.sub(r"\D", "", cpf_bruto)
    if len(digitos) != 11:
        return None
    return hashlib.sha256(f"{salt}{digitos}".encode("utf-8")).hexdigest()


def gerar_dataset_bronze(pasta_raiz: str) -> dict:
    """Gera arquivos TXT realistas da Camada Bronze em UTF-8 e versão legada CP1252."""
    rng = np.random.default_rng(RANDOM_SEED)
    t0 = time.perf_counter()

    pasta_prod_utf8 = os.path.join(pasta_raiz, "bronze_utf8", "BcodeSample")
    pasta_comp_utf8 = os.path.join(pasta_raiz, "bronze_utf8", "Purchase")
    pasta_prod_legado = os.path.join(pasta_raiz, "bronze_legado", "BcodeSample")
    pasta_comp_legado = os.path.join(pasta_raiz, "bronze_legado", "Purchase")

    for p in (pasta_prod_utf8, pasta_comp_utf8, pasta_prod_legado, pasta_comp_legado):
        os.makedirs(p, exist_ok=True)

    
    gabarito_produtos = {}
    for cod, nome, estoque, preco in CATALOGO_PRODUTOS:
        gabarito_produtos[cod] = nome
        conteudo = f"{nome}\n{estoque}\n{preco:.2f}"
        with open(os.path.join(pasta_prod_utf8, f"{cod}.txt"), "w", encoding="utf-8", newline="\n") as f:
            f.write(conteudo)
        
        with open(os.path.join(pasta_prod_legado, f"{cod}.txt"), "w", encoding="cp1252", newline="\n") as f:
            f.write(conteudo)

    
    with open(os.path.join(pasta_prod_utf8, "9990001.txt"), "w", encoding="utf-8") as f:
        f.write("Produto Sem Preço\n10\nINVALIDO")
    with open(os.path.join(pasta_prod_utf8, "9990002.txt"), "w", encoding="utf-8") as f:
        f.write("")

    
    cpfs_base = [f"{int(rng.integers(10**10, 10**11 - 1)):011d}" for _ in range(N_CLIENTES_BASE)]

    # Vendas em 90D
    gabarito_compras = {}
    order_id = 0
    total_vendas_identificadas = 0
    total_vendas_anonimas = 0
    faturamento_total_esperado = 0.0
    faturamento_identificado_esperado = 0.0
    faturamento_anonimo_esperado = 0.0

    for dia in range(N_DIAS_PRINCIPAL):
        data_atual = DATA_INICIO + timedelta(days=dia)
        fator_semana = FATOR_FIM_DE_SEMANA if data_atual.weekday() in (4, 5) else 1.0
        lam_dia = (LAMBDA_BASE + TENDENCIA_LAMBDA * dia) * fator_semana
        n_vendas_dia = max(1, int(rng.poisson(lam_dia)))

        for _ in range(n_vendas_dia):
            order_id += 1
            k_itens = int(min(10, 1 + rng.poisson(LAMBDA_ITENS_EXTRA)))
            indices_prod = rng.integers(0, len(CATALOGO_PRODUTOS), size=k_itens)
            itens = [CATALOGO_PRODUTOS[i] for i in indices_prod]

            subtotal = sum(item[3] for item in itens)
            if rng.random() < PROB_DESCONTO:
                desconto = round(subtotal * float(rng.uniform(0.05, 0.10)), 2)
            else:
                desconto = 0.0
            total = round(max(0.0, subtotal - desconto), 2)

            if rng.random() < PROB_CPF_INFORMADO:
                cpf_str = cpfs_base[int(rng.integers(0, N_CLIENTES_BASE))]
                total_vendas_identificadas += 1
                faturamento_identificado_esperado += total
            else:
                cpf_str = "Nao inserido"
                total_vendas_anonimas += 1
                faturamento_anonimo_esperado += total

            faturamento_total_esperado += total
            hora = int(rng.integers(8, 21))
            minuto = int(rng.integers(0, 60))
            segundo = int(rng.integers(0, 60))
            data_str = data_atual.replace(hour=hora, minute=minuto, second=segundo).strftime("%Y-%m-%d %H:%M:%S")

            linhas = [f"CPF: {cpf_str}"]
            nomes_itens = []
            for _, nome, _, preco in itens:
                linhas.append(nome)
                linhas.append(f"Preco: {preco:.2f}")
                nomes_itens.append(nome)
            linhas.append(f"Total: {total:.2f}")
            linhas.append(f"Desconto: {desconto:.2f}")
            linhas.append(f"Data: {data_str}")
            texto = "\n".join(linhas) + "\n"

            gabarito_compras[order_id] = nomes_itens
            with open(os.path.join(pasta_comp_utf8, f"purchase{order_id}.txt"), "w", encoding="utf-8", newline="\n") as f:
                f.write(texto)
            
            with open(os.path.join(pasta_comp_legado, f"purchase{order_id}.txt"), "w", encoding="utf-8", newline="\n") as f:
                f.write(texto)

    
    for k_err in range(1, 4):
        err_id = order_id + k_err
        with open(os.path.join(pasta_comp_utf8, f"purchase{err_id}.txt"), "w", encoding="utf-8") as f:
            f.write("CPF: Nao inserido\nRegistro corrompido sem total ou data\n")

    tempo_bronze = time.perf_counter() - t0
    return {
        "pasta_prod_utf8": pasta_prod_utf8,
        "pasta_comp_utf8": pasta_comp_utf8,
        "pasta_prod_legado": pasta_prod_legado,
        "pasta_comp_legado": pasta_comp_legado,
        "gabarito_produtos": gabarito_produtos,
        "gabarito_compras": gabarito_compras,
        "n_produtos_validos_gerados": len(CATALOGO_PRODUTOS),
        "n_produtos_corrompidos_gerados": 2,
        "n_compras_validas_geradas": order_id,
        "n_compras_corrompidas_geradas": 3,
        "n_vendas_identificadas": total_vendas_identificadas,
        "n_vendas_anonimas": total_vendas_anonimas,
        "faturamento_total_esperado": round(faturamento_total_esperado, 2),
        "faturamento_identificado_esperado": round(faturamento_identificado_esperado, 2),
        "faturamento_anonimo_esperado": round(faturamento_anonimo_esperado, 2),
        "tempo_geracao_bronze_s": round(tempo_bronze, 4),
    }


def avaliar_erros_encoding(info_bronze: dict) -> dict:
    """Mede a taxa de erros de encoding ANTES (legado) vs. DEPOIS (UTF-8 padronizado)."""
    def aplicar_traducoes_legado(texto: str) -> str:
        t = texto.replace("\ufffd", "c")
        for erro, correto in TRADUCOES_BR_LEGADO.items():
            t = t.replace(erro, correto)
        return t

    
    total_prod = len(info_bronze["gabarito_produtos"])
    erros_prod_legado_sem_dict = 0
    erros_prod_legado_com_dict = 0
    erros_prod_utf8 = 0
    exemplos_mojibake = []

    for cod, nome_esperado in info_bronze["gabarito_produtos"].items():
        arq_leg = os.path.join(info_bronze["pasta_prod_legado"], f"{cod}.txt")
        with open(arq_leg, "rb") as fb:
            lido_macroman = fb.read().decode("mac_roman", errors="replace").splitlines()[0].strip()
        lido_com_dict = aplicar_traducoes_legado(lido_macroman)
        if lido_macroman != nome_esperado:
            erros_prod_legado_sem_dict += 1
            if len(exemplos_mojibake) < 5:
                exemplos_mojibake.append({"original": nome_esperado, "legado_macroman": lido_macroman})
        if lido_com_dict != nome_esperado:
            erros_prod_legado_com_dict += 1

        arq_utf8 = os.path.join(info_bronze["pasta_prod_utf8"], f"{cod}.txt")
        with open(arq_utf8, "r", encoding="utf-8") as fu:
            lido_utf8 = fu.readline().strip()
        if lido_utf8 != nome_esperado:
            erros_prod_utf8 += 1

   
    total_comp = len(info_bronze["gabarito_compras"])
    erros_comp_legado_sem_dict = 0
    erros_comp_legado_com_dict = 0
    erros_comp_utf8 = 0

    for oid, nomes_esperados in info_bronze["gabarito_compras"].items():
        arq_leg = os.path.join(info_bronze["pasta_comp_legado"], f"purchase{oid}.txt")
        with open(arq_leg, "rb") as fb:
            linhas_iso = fb.read().decode("iso-8859-1", errors="replace").splitlines()
        itens_iso = [
            l.strip() for l in linhas_iso
            if l.strip() and not re.match(r"^(CPF:|Total:|Desconto:|Data:|Preco:|Pre)", l.strip())
        ]
        itens_iso_dict = [aplicar_traducoes_legado(x) for x in itens_iso]
        if itens_iso != nomes_esperados:
            erros_comp_legado_sem_dict += 1
        if itens_iso_dict != nomes_esperados:
            erros_comp_legado_com_dict += 1

        arq_utf8 = os.path.join(info_bronze["pasta_comp_utf8"], f"purchase{oid}.txt")
        with open(arq_utf8, "r", encoding="utf-8") as fu:
            linhas_u = fu.read().splitlines()
        itens_u = [
            l.strip() for l in linhas_u
            if l.strip() and not re.match(r"^(CPF:|Total:|Desconto:|Data:|Preco:)", l.strip())
        ]
        if itens_u != nomes_esperados:
            erros_comp_utf8 += 1

    return {
        "produtos_total": total_prod,
        "produtos_erros_legado_sem_dict": erros_prod_legado_sem_dict,
        "produtos_taxa_erro_legado_sem_dict_pct": round(100.0 * erros_prod_legado_sem_dict / total_prod, 2),
        "produtos_erros_legado_com_dict": erros_prod_legado_com_dict,
        "produtos_taxa_erro_legado_com_dict_pct": round(100.0 * erros_prod_legado_com_dict / total_prod, 2),
        "produtos_erros_utf8": erros_prod_utf8,
        "produtos_taxa_erro_utf8_pct": round(100.0 * erros_prod_utf8 / total_prod, 2),
        "compras_total": total_comp,
        "compras_erros_legado_sem_dict": erros_comp_legado_sem_dict,
        "compras_taxa_erro_legado_sem_dict_pct": round(100.0 * erros_comp_legado_sem_dict / total_comp, 2),
        "compras_erros_legado_com_dict": erros_comp_legado_com_dict,
        "compras_taxa_erro_legado_com_dict_pct": round(100.0 * erros_comp_legado_com_dict / total_comp, 2),
        "compras_erros_utf8": erros_comp_utf8,
        "compras_taxa_erro_utf8_pct": round(100.0 * erros_comp_utf8 / total_comp, 2),
        "exemplos_mojibake": exemplos_mojibake,
    }


def executar_pipeline_local(info_bronze: dict, pasta_raiz: str) -> tuple[dict, pd.DataFrame]:
    """Executa transformação Bronze->Prata (UTF-8 + SHA-256) e carga Prata->Ouro (SQLite normalizado)."""
    pasta_silver = os.path.join(pasta_raiz, "silver")
    os.makedirs(pasta_silver, exist_ok=True)
    csv_prod = os.path.join(pasta_silver, "silver_produtos.csv")
    csv_comp = os.path.join(pasta_silver, "silver_compras.csv")

    
    t0_silver = time.perf_counter()

    arquivos_prod = sorted(glob.glob(os.path.join(info_bronze["pasta_prod_utf8"], "*.txt")))
    registros_prod = []
    prod_descartados = 0
    for arq in arquivos_prod:
        cod = os.path.splitext(os.path.basename(arq))[0]
        with open(arq, "r", encoding="utf-8") as f:
            linhas = [l.strip() for l in f.read().splitlines()]
        try:
            if len(linhas) < 3 or not linhas[0]:
                raise ValueError("Linhas insuficientes")
            nome = linhas[0]
            estoque = int(linhas[1])
            preco = float(linhas[2])
            if preco < 0:
                raise ValueError("Preço negativo")
            registros_prod.append({"id_produto": cod, "nome_produto": nome, "estoque": estoque, "preco": preco})
        except Exception:
            prod_descartados += 1

    pd.DataFrame(registros_prod).to_csv(csv_prod, index=False, encoding="utf-8")

    arquivos_comp = sorted(glob.glob(os.path.join(info_bronze["pasta_comp_utf8"], "*.txt")))
    registros_comp = []
    comp_descartadas = 0
    cpfs_em_claro_na_prata = 0

    for arq in arquivos_comp:
        m_id = re.search(r"purchase(\d+)", os.path.basename(arq))
        if not m_id:
            comp_descartadas += 1
            continue
        order_id = int(m_id.group(1))
        with open(arq, "r", encoding="utf-8") as f:
            texto = f.read()

        m_cpf = re.search(r"CPF:\s*([^\n]+)", texto)
        m_tot = re.search(r"Total:\s*([\d.]+)", texto)
        m_desc = re.search(r"Desconto:\s*([\d.]+)", texto)
        m_data = re.search(r"Data:\s*([\d-]+\s[\d:]+)", texto)

        linhas_itens = [
            l.strip() for l in texto.splitlines()
            if l.strip() and not re.match(r"^(CPF:|Total:|Desconto:|Data:|Preco:|Preço:)", l.strip())
        ]

        if not (m_tot and m_data and linhas_itens):
            comp_descartadas += 1
            continue

        cpf_hash = pseudonimizar_cpf_local(m_cpf.group(1) if m_cpf else "", SALT_EXPERIMENTO)
        if cpf_hash and re.fullmatch(r"\d{11}", cpf_hash):
            cpfs_em_claro_na_prata += 1

        registros_comp.append(
            {
                "id_compra": order_id,
                "cpf_hash": cpf_hash,
                "valor_total": float(m_tot.group(1)),
                "valor_desconto": float(m_desc.group(1)) if m_desc else 0.0,
                "data_compra": m_data.group(1).strip(),
                "produtos_comprados": "||".join(linhas_itens),
            }
        )

    pd.DataFrame(registros_comp).to_csv(csv_comp, index=False, encoding="utf-8")
    tempo_silver = time.perf_counter() - t0_silver

     
    db_path = os.path.join(pasta_raiz, "gold_vendas.sqlite")
    conn = sqlite3.connect(db_path)
    cur = conn.cursor()
    cur.executescript(
        """
        PRAGMA foreign_keys = ON;
        CREATE TABLE Customers (CustomerNumber TEXT PRIMARY KEY);
        CREATE TABLE Products (
            ProductCode TEXT PRIMARY KEY,
            Name TEXT UNIQUE NOT NULL,
            Qtstock INTEGER NOT NULL,
            Price REAL NOT NULL
        );
        CREATE TABLE Orders (
            OrderNumber INTEGER PRIMARY KEY,
            CustomerNumber TEXT NULL REFERENCES Customers(CustomerNumber),
            OrderDate TEXT NOT NULL,
            Discount REAL NOT NULL DEFAULT 0.0
        );
        CREATE TABLE Payments (
            CheckNumber INTEGER PRIMARY KEY REFERENCES Orders(OrderNumber),
            CustomerNumber TEXT NULL REFERENCES Customers(CustomerNumber),
            Amount REAL NOT NULL
        );
        CREATE TABLE Orderdetails (
            OrderNumber INTEGER NOT NULL REFERENCES Orders(OrderNumber),
            ProductCode TEXT NOT NULL REFERENCES Products(ProductCode),
            Qtordered INTEGER NOT NULL,
            PriceEach REAL NOT NULL,
            PRIMARY KEY (OrderNumber, ProductCode)
        );
        """
    )

    def carregar_ouro_idempotente() -> float:
        t_start = time.perf_counter()
        df_p = pd.read_csv(csv_prod, encoding="utf-8", dtype={"id_produto": str})
        for _, r in df_p.iterrows():
            cur.execute(
                """
                INSERT INTO Products (ProductCode, Name, Qtstock, Price)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(ProductCode) DO UPDATE SET
                    Name = excluded.Name,
                    Qtstock = excluded.Qtstock,
                    Price = excluded.Price
                """,
                (r["id_produto"], r["nome_produto"], int(r["estoque"]), float(r["preco"])),
            )
        cur.execute("SELECT ProductCode, Name, Price FROM Products")
        mapa_p = {nome: (cod, float(preco)) for cod, nome, preco in cur.fetchall()}

        df_c = pd.read_csv(csv_comp, encoding="utf-8", dtype={"cpf_hash": str})
        for _, r in df_c.iterrows():
            oid = int(r["id_compra"])
            chash = None if pd.isna(r["cpf_hash"]) or str(r["cpf_hash"]).strip() == "" else str(r["cpf_hash"]).strip()
            if chash is not None:
                cur.execute("INSERT OR IGNORE INTO Customers (CustomerNumber) VALUES (?)", (chash,))
            cur.execute(
                """
                INSERT INTO Orders (OrderNumber, CustomerNumber, OrderDate, Discount)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(OrderNumber) DO UPDATE SET
                    CustomerNumber = excluded.CustomerNumber,
                    OrderDate = excluded.OrderDate,
                    Discount = excluded.Discount
                """,
                (oid, chash, r["data_compra"], float(r["valor_desconto"])),
            )
            cur.execute(
                """
                INSERT INTO Payments (CheckNumber, CustomerNumber, Amount)
                VALUES (?, ?, ?)
                ON CONFLICT(CheckNumber) DO UPDATE SET
                    CustomerNumber = excluded.CustomerNumber,
                    Amount = excluded.Amount
                """,
                (oid, chash, float(r["valor_total"])),
            )
            contagem = Counter([i.strip() for i in str(r["produtos_comprados"]).split("||") if i.strip()])
            for nome_item, qtd in contagem.items():
                if nome_item in mapa_p:
                    pcod, ppreco = mapa_p[nome_item]
                    cur.execute(
                        """
                        INSERT INTO Orderdetails (OrderNumber, ProductCode, Qtordered, PriceEach)
                        VALUES (?, ?, ?, ?)
                        ON CONFLICT(OrderNumber, ProductCode) DO UPDATE SET
                            Qtordered = excluded.Qtordered,
                            PriceEach = excluded.PriceEach
                        """,
                        (oid, pcod, int(qtd), ppreco),
                    )
        conn.commit()
        return time.perf_counter() - t_start

    
    tempos_gold = []
    snapshots_idempotencia = []
    for exec_n in range(1, 4):
        tempos_gold.append(carregar_ouro_idempotente())
        cur.execute("SELECT COUNT(*), SUM(Qtstock) FROM Products")
        n_prod, sum_est = cur.fetchone()
        cur.execute("SELECT COUNT(*), SUM(Qtordered) FROM Orderdetails")
        n_det, sum_qtd = cur.fetchone()
        cur.execute("SELECT COUNT(*) FROM Orders")
        n_ord = cur.fetchone()[0]
        cur.execute("SELECT COUNT(*) FROM Customers")
        n_cust = cur.fetchone()[0]
        snapshots_idempotencia.append(
            {
                "execucao": exec_n,
                "products_count": n_prod,
                "orders_count": n_ord,
                "customers_count": n_cust,
                "orderdetails_rows": n_det,
                "orderdetails_sum_qtordered": sum_qtd,
            }
        )

    idempotente_ok = (
        snapshots_idempotencia[0]["products_count"] == snapshots_idempotencia[2]["products_count"]
        and snapshots_idempotencia[0]["orderdetails_sum_qtordered"] == snapshots_idempotencia[2]["orderdetails_sum_qtordered"]
    )

    
    cur.execute(
        """
        SELECT COUNT(*), COALESCE(SUM(p.Amount), 0)
        FROM Orders o
        INNER JOIN Customers c ON o.CustomerNumber = c.CustomerNumber
        INNER JOIN Payments p ON o.CustomerNumber = p.CustomerNumber AND p.CheckNumber = o.OrderNumber
        """
    )
    pedidos_inner, fat_inner = cur.fetchone()

    cur.execute(
        """
        SELECT COUNT(*), COALESCE(SUM(p.Amount), 0)
        FROM Orders o
        LEFT JOIN Customers c ON o.CustomerNumber = c.CustomerNumber
        LEFT JOIN Payments p ON p.CheckNumber = o.OrderNumber
        """
    )
    pedidos_left, fat_left = cur.fetchone()

    
    t0_dql = time.perf_counter()
    df_diario = pd.read_sql_query(
        """
        SELECT DATE(o.OrderDate) AS DataVenda, SUM(p.Amount) AS TotalVendido, COUNT(*) AS QtdPedidos
        FROM Orders o
        LEFT JOIN Payments p ON p.CheckNumber = o.OrderNumber
        GROUP BY DATE(o.OrderDate)
        ORDER BY DATE(o.OrderDate) ASC
        """,
        conn,
    )
    tempo_dql = time.perf_counter() - t0_dql
    conn.close()

    metricas_pipeline = {
        "modo_execucao": "local (Python/Regex + SQLite espelho MySQL)",
        "bronze_produtos_arquivos": len(arquivos_prod),
        "silver_produtos_validos": len(registros_prod),
        "silver_produtos_descartados": prod_descartados,
        "bronze_compras_arquivos": len(arquivos_comp),
        "silver_compras_validas": len(registros_comp),
        "silver_compras_descartadas": comp_descartadas,
        "gold_customers_unicos_hash": snapshots_idempotencia[0]["customers_count"],
        "gold_products": snapshots_idempotencia[0]["products_count"],
        "gold_orders": snapshots_idempotencia[0]["orders_count"],
        "gold_orderdetails_linhas": snapshots_idempotencia[0]["orderdetails_rows"],
        "gold_orderdetails_unidades": snapshots_idempotencia[0]["orderdetails_sum_qtordered"],
        "cpfs_em_claro_na_prata": cpfs_em_claro_na_prata,
        "idempotencia_3_execucoes_ok": idempotente_ok,
        "snapshots_idempotencia": snapshots_idempotencia,
        "inner_join_legado_pedidos": pedidos_inner,
        "inner_join_legado_faturamento": round(float(fat_inner), 2),
        "left_join_refatorado_pedidos": pedidos_left,
        "left_join_refatorado_faturamento": round(float(fat_left), 2),
        "pedidos_perdidos_inner_join_pct": round(100.0 * (pedidos_left - pedidos_inner) / pedidos_left, 2),
        "faturamento_perdido_inner_join_pct": round(100.0 * (fat_left - fat_inner) / fat_left, 2),
        "tempo_bronze_para_silver_s": round(tempo_silver, 4),
        "tempo_silver_para_gold_1a_carga_s": round(tempos_gold[0], 4),
        "tempo_silver_para_gold_media_3_cargas_s": round(float(np.mean(tempos_gold)), 4),
        "tempo_consulta_dql_agregada_s": round(tempo_dql, 4),
    }
    return metricas_pipeline, df_diario


def avaliar_split_temporal_e_queda(df_diario: pd.DataFrame) -> tuple[dict, dict]:
    """Executa avaliação temporal (Cenário 1) e demonstração de max(0, y_hat) em queda (Cenário 2)."""
    t0_ml = time.perf_counter()

    df = df_diario.copy()
    df["Data"] = pd.to_datetime(df["DataVenda"])
    df["DiaSequencial"] = (df["Data"] - df["Data"].min()).dt.days

    n_treino = len(df) - N_DIAS_TESTE_PRINCIPAL
    df_treino = df.iloc[:n_treino].copy()
    df_teste = df.iloc[n_treino:].copy()

    modelo = LinearRegression()
    modelo.fit(df_treino[["DiaSequencial"]], df_treino["TotalVendido"])

    y_treino = df_treino["TotalVendido"].values
    y_teste = df_teste["TotalVendido"].values
    y_pred_treino = modelo.predict(df_treino[["DiaSequencial"]])
    y_pred_rl = np.maximum(0.0, modelo.predict(df_teste[["DiaSequencial"]]))

    y_pred_media = np.full_like(y_teste, fill_value=float(np.mean(y_treino)), dtype=float)
    serie_toda = df["TotalVendido"].values
    y_pred_dia_anterior = serie_toda[n_treino - 1 : -1]

    def calc_metricas(y_real, y_est):
        mae = mean_absolute_error(y_real, y_est)
        rmse = float(np.sqrt(mean_squared_error(y_real, y_est)))
        mape = float(np.mean(np.abs((y_real - y_est) / np.maximum(y_real, 1e-6))) * 100.0)
        r2 = float(r2_score(y_real, y_est))
        return {"MAE": round(mae, 2), "RMSE": round(rmse, 2), "MAPE_pct": round(mape, 2), "R2": round(r2, 4)}

    metricas_c1 = {
        "n_dias_total": len(df),
        "n_dias_treino": len(df_treino),
        "n_dias_teste": len(df_teste),
        "coef_angular_beta1": round(float(modelo.coef_[0]), 4),
        "intercepto_beta0": round(float(modelo.intercept_), 2),
        "r2_treino": round(float(r2_score(y_treino, y_pred_treino)), 4),
        "regressao_linear_teste": calc_metricas(y_teste, y_pred_rl),
        "baseline_media_teste": calc_metricas(y_teste, y_pred_media),
        "baseline_dia_anterior_teste": calc_metricas(y_teste, y_pred_dia_anterior),
    }

    
    rng_q = np.random.default_rng(RANDOM_SEED + 100)
    n_dias_q = 45
    n_treino_q = 30
    dias_q = np.arange(n_dias_q)
    datas_q = [DATA_INICIO + timedelta(days=int(d)) for d in dias_q]
    
    base_q = np.maximum(20.0, 560.0 - 18.0 * dias_q)
    y_q = np.maximum(0.0, base_q + rng_q.normal(0.0, 28.0, size=n_dias_q))

    X_q_treino = dias_q[:n_treino_q].reshape(-1, 1)
    y_q_treino = y_q[:n_treino_q]
    X_q_teste = dias_q[n_treino_q:].reshape(-1, 1)
    y_q_teste = y_q[n_treino_q:]

    modelo_q = LinearRegression()
    modelo_q.fit(X_q_treino, y_q_treino)
    y_q_pred_bruta = modelo_q.predict(X_q_teste)
    y_q_pred_max0 = np.maximum(0.0, y_q_pred_bruta)

    mae_bruta = float(mean_absolute_error(y_q_teste, y_q_pred_bruta))
    mae_max0 = float(mean_absolute_error(y_q_teste, y_q_pred_max0))
    rmse_bruta = float(np.sqrt(mean_squared_error(y_q_teste, y_q_pred_bruta)))
    rmse_max0 = float(np.sqrt(mean_squared_error(y_q_teste, y_q_pred_max0)))
    qtd_negativas = int(np.sum(y_q_pred_bruta < 0.0))

    metricas_c2 = {
        "n_dias_total": n_dias_q,
        "n_dias_treino": n_treino_q,
        "n_dias_teste": n_dias_q - n_treino_q,
        "coef_angular_beta1": round(float(modelo_q.coef_[0]), 4),
        "intercepto_beta0": round(float(modelo_q.intercept_), 2),
        "qtd_previsoes_negativas_brutas": qtd_negativas,
        "menor_previsao_bruta_rs": round(float(np.min(y_q_pred_bruta)), 2),
        "mae_sem_correcao_rs": round(mae_bruta, 2),
        "mae_com_max0_rs": round(mae_max0, 2),
        "reducao_mae_pct": round(100.0 * (mae_bruta - mae_max0) / mae_bruta, 2),
        "rmse_sem_correcao_rs": round(rmse_bruta, 2),
        "rmse_com_max0_rs": round(rmse_max0, 2),
        "reducao_rmse_pct": round(100.0 * (rmse_bruta - rmse_max0) / rmse_bruta, 2),
    }

    tempo_ml = time.perf_counter() - t0_ml
    metricas_c1["tempo_treino_avaliacao_ml_s"] = round(tempo_ml, 4)

    dados_plot = {
        "c1": {
            "df_treino": df_treino,
            "df_teste": df_teste,
            "y_pred_treino": y_pred_treino,
            "y_pred_rl": y_pred_rl,
            "y_pred_media": y_pred_media,
            "y_pred_dia_anterior": y_pred_dia_anterior,
        },
        "c2": {
            "datas": datas_q,
            "dias": dias_q,
            "n_treino": n_treino_q,
            "y_real": y_q,
            "y_pred_treino": modelo_q.predict(X_q_treino),
            "y_pred_bruta": y_q_pred_bruta,
            "y_pred_max0": y_q_pred_max0,
        },
    }
    return {"cenario_1_split_temporal": metricas_c1, "cenario_2_tendencia_queda": metricas_c2}, dados_plot


def gerar_graficos_sbc(enc: dict, pipe: dict, ml: dict, dados_plot: dict, pasta_saida: str) -> list[str]:
    """Exporta 3 figuras limpas em fundo branco (300 DPI) no padrão editorial SBC."""
    plt.rcParams.update(
        {
            "figure.facecolor": "white",
            "axes.facecolor": "white",
            "savefig.facecolor": "white",
            "axes.edgecolor": "#333333",
            "axes.linewidth": 0.9,
            "font.family": "DejaVu Sans",
            "font.size": 10,
            "axes.titlesize": 11,
            "axes.titleweight": "bold",
            "axes.labelsize": 10,
            "grid.color": "#d9d9d9",
            "grid.linestyle": "--",
            "grid.linewidth": 0.7,
        }
    )

    arquivos_gerados = []

    
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.5, 4.4), dpi=300)

    categorias = ["Produtos\n(BcodeSample)", "Compras\n(Purchase)"]
    x = np.arange(len(categorias))
    largura = 0.25

    v_sem_dict = [enc["produtos_taxa_erro_legado_sem_dict_pct"], enc["compras_taxa_erro_legado_sem_dict_pct"]]
    v_com_dict = [enc["produtos_taxa_erro_legado_com_dict_pct"], enc["compras_taxa_erro_legado_com_dict_pct"]]
    v_utf8 = [enc["produtos_taxa_erro_utf8_pct"], enc["compras_taxa_erro_utf8_pct"]]

    b1 = ax1.bar(x - largura, v_sem_dict, largura, label="Legado (sem dicionário)", color="#c0392b", edgecolor="#333")
    b2 = ax1.bar(x, v_com_dict, largura, label="Legado (com TRADUCOES_BR)", color="#e67e22", edgecolor="#333")
    b3 = ax1.bar(x + largura, v_utf8, largura, label="Refatorado (UTF-8 fim a fim)", color="#1f618d", edgecolor="#333")

    for barras in (b1, b2, b3):
        for bar in barras:
            h = bar.get_height()
            ax1.annotate(
                f"{h:.1f}%",
                xy=(bar.get_x() + bar.get_width() / 2, h),
                xytext=(0, 3),
                textcoords="offset points",
                ha="center",
                va="bottom",
                fontsize=8.5,
                fontweight="bold",
            )

    ax1.set_title("(a) Taxa de registros com erro de encoding")
    ax1.set_ylabel("Registros corrompidos (%)")
    ax1.set_xticks(x)
    ax1.set_xticklabels(categorias)
    ax1.set_ylim(0, 134)
    ax1.grid(axis="y", alpha=0.8)
    ax1.set_axisbelow(True)
    ax1.spines["top"].set_visible(False)
    ax1.spines["right"].set_visible(False)
    ax1.legend(frameon=True, facecolor="white", edgecolor="#cccccc", fontsize=8.5, loc="upper left")

    
    metodos_join = ["INNER JOIN\n(Legado)", "LEFT JOIN +\nOrderNumber (Novo)"]
    pct_pedidos = [
        100.0 * pipe["inner_join_legado_pedidos"] / pipe["left_join_refatorado_pedidos"],
        100.0,
    ]
    pct_fat = [
        100.0 * pipe["inner_join_legado_faturamento"] / pipe["left_join_refatorado_faturamento"],
        100.0,
    ]
    xj = np.arange(len(metodos_join))
    w2 = 0.30
    j1 = ax2.bar(xj - w2 / 2, pct_pedidos, w2, label="Pedidos preservados (%)", color="#2e86c1", edgecolor="#333")
    j2 = ax2.bar(xj + w2 / 2, pct_fat, w2, label="Faturamento preservado (%)", color="#27ae60", edgecolor="#333")

    for barras in (j1, j2):
        for bar in barras:
            h = bar.get_height()
            ax2.annotate(
                f"{h:.1f}%",
                xy=(bar.get_x() + bar.get_width() / 2, h),
                xytext=(0, 3),
                textcoords="offset points",
                ha="center",
                va="bottom",
                fontsize=8.5,
                fontweight="bold",
            )

    ax2.set_title("(b) Cobertura de vendas com 40% de CPFs nulos")
    ax2.set_ylabel("Cobertura sobre o total real (%)")
    ax2.set_xticks(xj)
    ax2.set_xticklabels(metodos_join)
    ax2.set_ylim(0, 126)
    ax2.grid(axis="y", alpha=0.8)
    ax2.set_axisbelow(True)
    ax2.spines["top"].set_visible(False)
    ax2.spines["right"].set_visible(False)
    ax2.legend(frameon=True, facecolor="white", edgecolor="#cccccc", fontsize=8.5, loc="upper left")

    plt.tight_layout(pad=1.6)
    f1 = os.path.join(pasta_saida, "fig1_erros_encoding_e_integridade.png")
    plt.savefig(f1, dpi=300, bbox_inches="tight")
    plt.close(fig)
    arquivos_gerados.append(f1)

    
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12.0, 4.5), dpi=300, gridspec_kw={"width_ratios": [1.65, 1.0]})
    c1 = dados_plot["c1"]
    m1 = ml["cenario_1_split_temporal"]

    ax1.plot(c1["df_treino"]["Data"], c1["df_treino"]["TotalVendido"], color="#7f8c8d", lw=1.2, alpha=0.85, label="Real (Treino: 75 dias)")
    ax1.plot(c1["df_teste"]["Data"], c1["df_teste"]["TotalVendido"], color="#1c2833", lw=1.8, marker="o", ms=3.5, label="Real (Teste: 15 dias)")
    ax1.plot(c1["df_treino"]["Data"], c1["y_pred_treino"], color="#1f618d", lw=1.4, ls="--", alpha=0.7)
    ax1.plot(c1["df_teste"]["Data"], c1["y_pred_rl"], color="#1f618d", lw=2.2, label="Regressão Linear")
    ax1.plot(c1["df_teste"]["Data"], c1["y_pred_media"], color="#c0392b", lw=1.6, ls=":", label="Baseline Média")
    ax1.plot(c1["df_teste"]["Data"], c1["y_pred_dia_anterior"], color="#d35400", lw=1.5, ls="-.", alpha=0.85, label="Baseline Dia Anterior")

    data_corte = c1["df_teste"]["Data"].iloc[0]
    ax1.axvline(data_corte, color="#555555", ls="--", lw=1.0)
    ax1.set_ylim(180, 1270)
    ax1.text(data_corte, 1245, " Início Teste (15d)", fontsize=8.5, va="top", color="#222222",
             bbox=dict(boxstyle="round,pad=0.2", facecolor="white", edgecolor="none", alpha=0.85))

    ax1.set_title("(a) Faturamento diário e split temporal (75 / 15 dias)")
    ax1.set_xlabel("Data")
    ax1.set_ylabel("Faturamento diário (R$)")
    ax1.xaxis.set_major_locator(mdates.DayLocator(interval=15))
    ax1.xaxis.set_major_formatter(mdates.DateFormatter("%d/%m"))
    ax1.grid(True, alpha=0.75)
    ax1.spines["top"].set_visible(False)
    ax1.spines["right"].set_visible(False)
    ax1.legend(frameon=True, facecolor="white", edgecolor="#cccccc", fontsize=8.0, loc="upper left")

    modelos_lbl = ["Regressão\nLinear", "Baseline\nDia Anterior", "Baseline\nMédia Hist."]
    maes = [
        m1["regressao_linear_teste"]["MAE"],
        m1["baseline_dia_anterior_teste"]["MAE"],
        m1["baseline_media_teste"]["MAE"],
    ]
    cores_m = ["#1f618d", "#d35400", "#c0392b"]
    bars = ax2.bar(modelos_lbl, maes, width=0.52, color=cores_m, edgecolor="#333")
    for b in bars:
        h = b.get_height()
        ax2.annotate(
            f"R$ {h:.2f}",
            xy=(b.get_x() + b.get_width() / 2, h),
            xytext=(0, 4),
            textcoords="offset points",
            ha="center",
            va="bottom",
            fontsize=9,
            fontweight="bold",
        )
    ax2.set_title("(b) Comparativo de MAE no teste (15 dias)")
    ax2.set_ylabel("Erro Médio Absoluto — MAE (R$)")
    ax2.set_ylim(0, max(maes) * 1.22)
    ax2.grid(axis="y", alpha=0.8)
    ax2.set_axisbelow(True)
    ax2.spines["top"].set_visible(False)
    ax2.spines["right"].set_visible(False)

    plt.tight_layout(pad=1.6)
    f2 = os.path.join(pasta_saida, "fig2_split_temporal_regressao_vs_baselines.png")
    plt.savefig(f2, dpi=300, bbox_inches="tight")
    plt.close(fig)
    arquivos_gerados.append(f2)

    
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12.0, 4.4), dpi=300, gridspec_kw={"width_ratios": [1.65, 1.0]})
    c2 = dados_plot["c2"]
    m2 = ml["cenario_2_tendencia_queda"]
    nt = c2["n_treino"]

    ax1.plot(c2["dias"][:nt], c2["y_real"][:nt], color="#7f8c8d", lw=1.3, label="Real (Treino: 30 dias)")
    ax1.plot(c2["dias"][nt:], c2["y_real"][nt:], color="#1c2833", lw=1.8, marker="o", ms=3.5, label="Real (Teste: 15 dias)")
    ax1.plot(c2["dias"][:nt], c2["y_pred_treino"], color="#1f618d", lw=1.3, ls="--", alpha=0.65)
    ax1.plot(c2["dias"][nt:], c2["y_pred_bruta"], color="#c0392b", lw=2.0, ls="--", label=r"Regressão Linear bruta ($\hat{y}$)")
    ax1.plot(c2["dias"][nt:], c2["y_pred_max0"], color="#27ae60", lw=2.3, label=r"Corrigida $\max(0, \hat{y})$")

    ax1.axhline(0, color="#000000", lw=1.0)
    ax1.axvline(nt, color="#555555", ls="--", lw=1.0)
    y_min_plot = min(-60.0, float(np.min(c2["y_pred_bruta"])) * 1.18)
    ax1.set_ylim(y_min_plot, float(np.max(c2["y_real"])) * 1.10)
    ax1.axhspan(y_min_plot, 0, color="#f5b7b1", alpha=0.30, label="Região inválida (< R$ 0)")

    ax1.set_title("(a) Extrapolação em tendência de queda e correção de não negatividade")
    ax1.set_xlabel("Dia sequencial (t)")
    ax1.set_ylabel("Faturamento diário (R$)")
    ax1.grid(True, alpha=0.75)
    ax1.spines["top"].set_visible(False)
    ax1.spines["right"].set_visible(False)
    ax1.legend(frameon=True, facecolor="white", edgecolor="#cccccc", fontsize=8.0, loc="upper right")

    metricas_q_lbl = ["MAE", "RMSE"]
    xq = np.arange(len(metricas_q_lbl))
    wq = 0.32
    vals_bruta = [m2["mae_sem_correcao_rs"], m2["rmse_sem_correcao_rs"]]
    vals_max0 = [m2["mae_com_max0_rs"], m2["rmse_com_max0_rs"]]

    qb1 = ax2.bar(xq - wq / 2, vals_bruta, wq, label=r"Sem correção ($\hat{y}$)", color="#c0392b", edgecolor="#333")
    qb2 = ax2.bar(xq + wq / 2, vals_max0, wq, label=r"Com $\max(0, \hat{y})$", color="#27ae60", edgecolor="#333")
    for barras in (qb1, qb2):
        for bar in barras:
            h = bar.get_height()
            ax2.annotate(
                f"R$ {h:.2f}",
                xy=(bar.get_x() + bar.get_width() / 2, h),
                xytext=(0, 3),
                textcoords="offset points",
                ha="center",
                va="bottom",
                fontsize=8.5,
                fontweight="bold",
            )
    ax2.set_title("(b) Impacto no erro de teste (15 dias)")
    ax2.set_ylabel("Erro no conjunto de teste (R$)")
    ax2.set_xticks(xq)
    ax2.set_xticklabels(metricas_q_lbl)
    ax2.set_ylim(0, max(vals_bruta) * 1.25)
    ax2.grid(axis="y", alpha=0.8)
    ax2.set_axisbelow(True)
    ax2.spines["top"].set_visible(False)
    ax2.spines["right"].set_visible(False)
    ax2.legend(frameon=True, facecolor="white", edgecolor="#cccccc", fontsize=8.5, loc="upper left")

    plt.tight_layout(pad=1.6)
    f3 = os.path.join(pasta_saida, "fig3_tendencia_queda_max_zero.png")
    plt.savefig(f3, dpi=300, bbox_inches="tight")
    plt.close(fig)
    arquivos_gerados.append(f3)

    return arquivos_gerados


def main():
    parser = argparse.ArgumentParser(description="Experimentos reprodutíveis do TCC (Artigo SBC).")
    parser.add_argument(
        "--modo",
        choices=["local", "producao"],
        default="local",
        help="local: executa com parser UTF-8 + SQLite; producao: executa PySpark + MySQL reais.",
    )
    parser.add_argument(
        "--saida",
        default=".",
        help="Diretório para salvar JSON, CSV e gráficos PNG.",
    )
    args = parser.parse_args()
    os.makedirs(args.saida, exist_ok=True)

    pasta_tmp = tempfile.mkdtemp(prefix="tcc_exp_")
    try:
        info_bronze = gerar_dataset_bronze(pasta_tmp)
        enc_res = avaliar_erros_encoding(info_bronze)

        if args.modo == "producao":
            
            os.environ["BRONZE_BASE_DIR"] = os.path.join(pasta_tmp, "bronze_utf8")
            os.environ["SILVER_BASE_DIR"] = os.path.join(pasta_tmp, "silver_spark")
            os.environ["CPF_HASH_SALT"] = SALT_EXPERIMENTO
            import importlib
            import mysql.connector
            from config_seguranca import obter_db_config

            mod_q = importlib.import_module("2Query")

            
            conn_reset = mysql.connector.connect(**obter_db_config())
            cur_reset = conn_reset.cursor()
            for tabela in ("Orderdetails", "Payments", "Orders", "Products", "Customers"):
                cur_reset.execute(f"DELETE FROM {tabela}")
            conn_reset.commit()
            cur_reset.close()
            conn_reset.close()

            t0_s = time.perf_counter()
            m_silver = mod_q.processar_bronze_para_silver()
            t_silver = time.perf_counter() - t0_s

            
            cpfs_em_claro_na_prata = 0
            csvs_silver_comp = glob.glob(os.path.join(os.environ["SILVER_BASE_DIR"], "silver_compras", "*.csv"))
            if csvs_silver_comp:
                df_sc_audit = pd.read_csv(csvs_silver_comp[0], encoding="utf-8", dtype=str)
                if "cpf_hash" in df_sc_audit.columns:
                    cpfs_em_claro_na_prata = int(
                        df_sc_audit["cpf_hash"].dropna().astype(str).str.fullmatch(r"\d{11}").sum()
                    )

            
            tempos_g = []
            snapshots_idempotencia = []
            m_gold = {}
            for exec_n in range(1, 4):
                t0_g = time.perf_counter()
                m_gold = mod_q.importar_silver_para_sql()
                tempos_g.append(time.perf_counter() - t0_g)

                conn_chk = mysql.connector.connect(**obter_db_config())
                cur_chk = conn_chk.cursor()
                cur_chk.execute("SELECT COUNT(*) FROM Products")
                n_prod = int(cur_chk.fetchone()[0])
                cur_chk.execute("SELECT COUNT(*) FROM Orders")
                n_ord = int(cur_chk.fetchone()[0])
                cur_chk.execute("SELECT COUNT(*) FROM Customers")
                n_cust = int(cur_chk.fetchone()[0])
                cur_chk.execute("SELECT COUNT(*), COALESCE(SUM(Qtordered), 0) FROM Orderdetails")
                row_det = cur_chk.fetchone()
                n_det, sum_qtd = int(row_det[0]), int(row_det[1])
                cur_chk.close()
                conn_chk.close()

                snapshots_idempotencia.append(
                    {
                        "execucao": exec_n,
                        "products_count": n_prod,
                        "orders_count": n_ord,
                        "customers_count": n_cust,
                        "orderdetails_rows": n_det,
                        "orderdetails_sum_qtordered": sum_qtd,
                    }
                )

            idempotente_ok = (
                snapshots_idempotencia[0]["products_count"] == snapshots_idempotencia[2]["products_count"]
                and snapshots_idempotencia[0]["orderdetails_sum_qtordered"]
                == snapshots_idempotencia[2]["orderdetails_sum_qtordered"]
            )

            conn = mysql.connector.connect(**obter_db_config())
            cur = conn.cursor()

            t0_dql = time.perf_counter()
            cur.execute(
                """
                SELECT DATE(o.OrderDate) AS DataVenda, SUM(p.Amount) AS TotalVendido, COUNT(*) AS QtdPedidos
                FROM Orders o
                LEFT JOIN Payments p ON p.CheckNumber = o.OrderNumber
                GROUP BY DATE(o.OrderDate)
                ORDER BY DATE(o.OrderDate) ASC
                """
            )
            rows_diario = cur.fetchall()
            t_dql = time.perf_counter() - t0_dql

            df_diario = pd.DataFrame(
                [
                    {
                        "DataVenda": str(r[0]),
                        "TotalVendido": float(r[1] or 0.0),
                        "QtdPedidos": int(r[2] or 0),
                    }
                    for r in rows_diario
                ]
            )

            cur.execute(
                """
                SELECT COUNT(*), COALESCE(SUM(p.Amount), 0)
                FROM Orders o
                INNER JOIN Customers c ON o.CustomerNumber = c.CustomerNumber
                INNER JOIN Payments p ON o.CustomerNumber = p.CustomerNumber AND p.CheckNumber = o.OrderNumber
                """
            )
            r_in = cur.fetchone()
            pedidos_inner, fat_inner = int(r_in[0]), float(r_in[1] or 0.0)

            cur.execute(
                """
                SELECT COUNT(*), COALESCE(SUM(p.Amount), 0)
                FROM Orders o
                LEFT JOIN Customers c ON o.CustomerNumber = c.CustomerNumber
                LEFT JOIN Payments p ON p.CheckNumber = o.OrderNumber
                """
            )
            r_lt = cur.fetchone()
            pedidos_left, fat_left = int(r_lt[0]), float(r_lt[1] or 0.0)

            cur.close()
            conn.close()

            pipe_res = {
                "modo_execucao": "producao (PySpark + MySQL)",
                **m_silver,
                **m_gold,
                "gold_customers_unicos_hash": snapshots_idempotencia[0]["customers_count"],
                "gold_products": snapshots_idempotencia[0]["products_count"],
                "gold_orders": snapshots_idempotencia[0]["orders_count"],
                "gold_orderdetails_linhas": snapshots_idempotencia[0]["orderdetails_rows"],
                "gold_orderdetails_unidades": snapshots_idempotencia[0]["orderdetails_sum_qtordered"],
                "cpfs_em_claro_na_prata": cpfs_em_claro_na_prata,
                "idempotencia_3_execucoes_ok": idempotente_ok,
                "snapshots_idempotencia": snapshots_idempotencia,
                "inner_join_legado_pedidos": pedidos_inner,
                "inner_join_legado_faturamento": round(fat_inner, 2),
                "left_join_refatorado_pedidos": pedidos_left,
                "left_join_refatorado_faturamento": round(fat_left, 2),
                "pedidos_perdidos_inner_join_pct": round(100.0 * (pedidos_left - pedidos_inner) / pedidos_left, 2)
                if pedidos_left > 0
                else 0.0,
                "faturamento_perdido_inner_join_pct": round(100.0 * (fat_left - fat_inner) / fat_left, 2)
                if fat_left > 0
                else 0.0,
                "tempo_bronze_para_silver_s": round(t_silver, 4),
                "tempo_silver_para_gold_1a_carga_s": round(tempos_g[0], 4),
                "tempo_silver_para_gold_media_3_cargas_s": round(float(np.mean(tempos_g)), 4),
                "tempo_consulta_dql_agregada_s": round(t_dql, 4),
            }
        else:
            pipe_res, df_diario = executar_pipeline_local(info_bronze, pasta_tmp)

        ml_res, dados_plot = avaliar_split_temporal_e_queda(df_diario)
        figs = gerar_graficos_sbc(enc_res, pipe_res, ml_res, dados_plot, args.saida)

        resumo_completo = {
            "parametros_gerador": {
                "seed": RANDOM_SEED,
                "n_dias_principal": N_DIAS_PRINCIPAL,
                "n_dias_teste": N_DIAS_TESTE_PRINCIPAL,
                "catalogo_produtos_validos": info_bronze["n_produtos_validos_gerados"],
                "produtos_corrompidos_injetados": info_bronze["n_produtos_corrompidos_gerados"],
                "compras_validas_geradas": info_bronze["n_compras_validas_geradas"],
                "compras_corrompidas_injetadas": info_bronze["n_compras_corrompidas_geradas"],
                "vendas_identificadas_cpf": info_bronze["n_vendas_identificadas"],
                "vendas_anonimas_sem_cpf": info_bronze["n_vendas_anonimas"],
                "distribuicao_vendas_dia": "Poisson((18.0 + 0.15*t) * s_t), s_t=1.18 sex/sab, 1.0 demais",
                "distribuicao_itens_venda": "min(10, 1 + Poisson(2.2))",
                "tempo_geracao_bronze_s": info_bronze["tempo_geracao_bronze_s"],
            },
            "encoding_antes_depois": enc_res,
            "pipeline_e_integridade": pipe_res,
            "experimentos_ml": ml_res,
            "figuras_geradas": [os.path.basename(f) for f in figs],
        }

        caminho_json = os.path.join(args.saida, "resultados_experimentos.json")
        with open(caminho_json, "w", encoding="utf-8") as fj:
            json.dump(resumo_completo, fj, ensure_ascii=False, indent=2)

        
        caminho_csv = os.path.join(args.saida, "resumo_metricas.csv")
        linhas_csv = [
            ("Encoding Produtos (Legado sem dict)", f"{enc_res['produtos_taxa_erro_legado_sem_dict_pct']}%"),
            ("Encoding Produtos (Legado TRADUCOES_BR)", f"{enc_res['produtos_taxa_erro_legado_com_dict_pct']}%"),
            ("Encoding Produtos (UTF-8 padronizado)", f"{enc_res['produtos_taxa_erro_utf8_pct']}%"),
            ("Encoding Compras (Legado sem dict)", f"{enc_res['compras_taxa_erro_legado_sem_dict_pct']}%"),
            ("Encoding Compras (Legado TRADUCOES_BR)", f"{enc_res['compras_taxa_erro_legado_com_dict_pct']}%"),
            ("Encoding Compras (UTF-8 padronizado)", f"{enc_res['compras_taxa_erro_utf8_pct']}%"),
            ("Pedidos perdidos no INNER JOIN legado", f"{pipe_res['pedidos_perdidos_inner_join_pct']}%"),
            ("Faturamento perdido no INNER JOIN legado", f"{pipe_res['faturamento_perdido_inner_join_pct']}%"),
            ("MAE Teste (15d) - Regressão Linear", f"R$ {ml_res['cenario_1_split_temporal']['regressao_linear_teste']['MAE']}"),
            ("MAE Teste (15d) - Baseline Média", f"R$ {ml_res['cenario_1_split_temporal']['baseline_media_teste']['MAE']}"),
            ("MAE Teste (15d) - Baseline Dia Anterior", f"R$ {ml_res['cenario_1_split_temporal']['baseline_dia_anterior_teste']['MAE']}"),
            ("Tendência Queda - MAE sem max(0, y_hat)", f"R$ {ml_res['cenario_2_tendencia_queda']['mae_sem_correcao_rs']}"),
            ("Tendência Queda - MAE com max(0, y_hat)", f"R$ {ml_res['cenario_2_tendencia_queda']['mae_com_max0_rs']}"),
            ("Tendência Queda - Redução de MAE", f"{ml_res['cenario_2_tendencia_queda']['reducao_mae_pct']}%"),
        ]
        with open(caminho_csv, "w", encoding="utf-8", newline="") as fc:
            writer = csv.writer(fc)
            writer.writerow(["Metrica", "Valor"])
            writer.writerows(linhas_csv)

        print(json.dumps(resumo_completo, ensure_ascii=False, indent=2))
    finally:
        shutil.rmtree(pasta_tmp, ignore_errors=True)


if __name__ == "__main__":
    main()
