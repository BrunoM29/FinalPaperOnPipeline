
from datetime import timedelta

import customtkinter as ctk
import mysql.connector
import numpy as np
import pandas as pd
from sklearn.linear_model import LinearRegression
from sklearn.metrics import mean_absolute_error, r2_score

from config_seguranca import obter_db_config

ctk.set_appearance_mode("dark")
ctk.set_default_color_theme("blue")

TABELAS_PERMITIDAS = {"Orders", "Products", "Customers", "Payments", "Orderdetails"}


class DashboardBI(ctk.CTk):
    def __init__(self):
        super().__init__()
        self.title("Camada Ouro - Visualizador e Previsão de Faturamento")
        self.geometry("940x640")
        self.db_config = obter_db_config()

        self.sidebar = ctk.CTkFrame(self, width=220, corner_radius=0)
        self.sidebar.pack(side="left", fill="y")

        self.lbl_menu = ctk.CTkLabel(self.sidebar, text="Relatórios", font=("Roboto", 20, "bold"))
        self.lbl_menu.pack(pady=20, padx=10)

        self.var_somente_identificados = ctk.BooleanVar(value=False)
        self.chk_identificados = ctk.CTkCheckBox(
            self.sidebar,
            text="Apenas clientes\nidentificados (CPF)",
            variable=self.var_somente_identificados,
        )
        self.chk_identificados.pack(pady=10, padx=15)

        self.btn_orders = ctk.CTkButton(
            self.sidebar, text="Ver Compras", command=lambda: self.carregar_dados("Orders")
        )
        self.btn_orders.pack(pady=10, padx=20)

        self.btn_ia = ctk.CTkButton(
            self.sidebar,
            text="Prever Faturamento",
            fg_color="green",
            hover_color="darkgreen",
            command=self.prever_vendas,
        )
        self.btn_ia.pack(pady=30, padx=20)

        self.main_view = ctk.CTkFrame(self)
        self.main_view.pack(side="right", fill="both", expand=True, padx=20, pady=20)
        self.txt_display = ctk.CTkTextbox(self.main_view, font=("Consolas", 13))
        self.txt_display.pack(fill="both", expand=True, padx=10, pady=10)

    def carregar_dados(self, tabela: str):
        self.txt_display.delete("0.0", "end")
        if tabela not in TABELAS_PERMITIDAS:
            self.txt_display.insert("end", "Tabela não autorizada.\n")
            return

        self.txt_display.insert("end", f"--- Dados Carregados: {tabela} ---\n\n")
        conn = None
        cursor = None
        try:
            conn = mysql.connector.connect(**self.db_config)
            cursor = conn.cursor()
            cursor.execute(f"SELECT * FROM {tabela} LIMIT 50")
            resultados = cursor.fetchall()
            if not resultados:
                self.txt_display.insert("end", "Nenhum registro encontrado.\n")
                return

            colunas = [desc[0] for desc in cursor.description]
            self.txt_display.insert("end", " | ".join(colunas) + "\n" + "-" * 70 + "\n")
            for linha in resultados:
                self.txt_display.insert("end", " | ".join(str(item) for item in linha) + "\n")
        except Exception as exc:
            self.txt_display.insert("end", f"Erro ao consultar banco: {exc}\n")
        finally:
            if cursor:
                cursor.close()
            if conn and conn.is_connected():
                conn.close()

    def prever_vendas(self):
        self.txt_display.delete("0.0", "end")
        somente_identificados = self.var_somente_identificados.get()
        escopo = "Clientes identificados (CPF)" if somente_identificados else "Todas as vendas (LEFT JOIN)"
        self.txt_display.insert("end", f"--- Regressão Linear Simples ({escopo}) ---\n\n")

        conn = None
        cursor = None
        try:
            conn = mysql.connector.connect(**self.db_config)
            cursor = conn.cursor(buffered=True)

            
            filtro_cliente = "WHERE o.CustomerNumber IS NOT NULL" if somente_identificados else ""
            sql_vendas_agrupadas = f"""
                SELECT DATE(o.OrderDate) AS DataVenda, SUM(p.Amount) AS TotalVendido
                FROM Orders o
                LEFT JOIN Payments p ON p.CheckNumber = o.OrderNumber
                {filtro_cliente}
                GROUP BY DATE(o.OrderDate)
                ORDER BY DATE(o.OrderDate) ASC
            """
            cursor.execute(sql_vendas_agrupadas)
            resultados = cursor.fetchall()

            if len(resultados) < 5:
                self.txt_display.insert(
                    "end", "Aviso: são necessários ao menos 5 dias de histórico para validação temporal.\n"
                )
                return

            df = pd.DataFrame(
                {
                    "Data": pd.to_datetime([r[0] for r in resultados]),
                    "TotalVendido": [float(r[1] or 0.0) for r in resultados],
                }
            )
            df["DiaSequencial"] = (df["Data"] - df["Data"].min()).dt.days

            
            n_teste = max(2, int(round(len(df) * 0.2)))
            df_treino = df.iloc[:-n_teste]
            df_teste = df.iloc[-n_teste:]

            modelo_val = LinearRegression()
            modelo_val.fit(df_treino[["DiaSequencial"]], df_treino["TotalVendido"])
            y_pred_rl = np.maximum(0.0, modelo_val.predict(df_teste[["DiaSequencial"]]))

            y_true = df_teste["TotalVendido"].values
            y_pred_media = np.full_like(y_true, fill_value=df_treino["TotalVendido"].mean(), dtype=float)
            serie_completa = df["TotalVendido"].values
            y_pred_dia_ant = serie_completa[len(df_treino) - 1 : -1]

            mae_rl = mean_absolute_error(y_true, y_pred_rl)
            mae_media = mean_absolute_error(y_true, y_pred_media)
            mae_dia_ant = mean_absolute_error(y_true, y_pred_dia_ant)

            
            modelo_final = LinearRegression()
            modelo_final.fit(df[["DiaSequencial"]], df["TotalVendido"])
            proximo_dia = pd.DataFrame({"DiaSequencial": [df["DiaSequencial"].max() + 1]})
            previsao_bruta = float(modelo_final.predict(proximo_dia)[0])
            previsao_ajustada = max(0.0, previsao_bruta)
            proxima_data = df["Data"].max() + timedelta(days=1)

            self.txt_display.insert("end", "Histórico Recente de Faturamento:\n")
            for _, row in df.tail(5).iterrows():
                self.txt_display.insert(
                    "end", f"Data: {row['Data'].strftime('%d/%m/%Y')} | Faturamento: R$ {row['TotalVendido']:.2f}\n"
                )

            self.txt_display.insert("end", "\n" + "=" * 62 + "\n")
            self.txt_display.insert(
                "end",
                f">> PREVISÃO PARA {proxima_data.strftime('%d/%m/%Y')}: R$ {previsao_ajustada:.2f} "
                f"(bruta: R$ {previsao_bruta:.2f})\n",
            )
            self.txt_display.insert("end", "=" * 62 + "\n")
            self.txt_display.insert(
                "end",
                f"Validação Temporal (últimos {n_teste} dias):\n"
                f"  MAE Regressão Linear [max(0, y_hat)]: R$ {mae_rl:.2f}\n"
                f"  MAE Baseline Média Histórica:         R$ {mae_media:.2f}\n"
                f"  MAE Baseline Dia Anterior (Naive):    R$ {mae_dia_ant:.2f}\n"
                f"  R² em treino completo (ajuste linear): {r2_score(df['TotalVendido'], modelo_final.predict(df[['DiaSequencial']])):.4f}\n",
            )
        except Exception as exc:
            self.txt_display.insert("end", f"Erro no processamento analítico: {exc}\n")
        finally:
            if cursor:
                cursor.close()
            if conn and conn.is_connected():
                conn.close()


if __name__ == "__main__":
    app = DashboardBI()
    app.mainloop()
