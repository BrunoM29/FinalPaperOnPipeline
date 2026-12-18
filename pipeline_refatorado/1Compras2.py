
import os
from datetime import datetime
from fpdf import FPDF

from config_seguranca import mascarar_cpf_cupom, normalizar_cpf, obter_caminhos


def _texto_pdf_seguro(texto: str) -> str:
    
    return str(texto).encode("latin-1", "replace").decode("latin-1")


class CupomFiscal(FPDF):
    def header(self):
        self.set_font("Arial", "B", 12)
        self.cell(0, 5, "S. Compras", ln=True, align="C")
        self.set_font("Arial", "", 9)
        self.cell(0, 5, "Proto-Cupom Fiscal - PDV", ln=True, align="C")
        self.cell(0, 5, "-" * 35, ln=True, align="C")

    def footer(self):
        self.set_y(-15)
        self.set_font("Arial", "I", 8)
        self.cell(0, 10, "Agradecemos a preferencia!", 0, 0, align="C")


def registrar_compra() -> None:
    caminhos = obter_caminhos()
    pasta_produtos = caminhos["bronze_produtos"]
    pasta_compras = caminhos["bronze_compras"]
    os.makedirs(pasta_compras, exist_ok=True)

    itens_nomes = []
    itens_precos = []
    soma = 0.0

    print("\n==== Sistema de Compras ====")
    while True:
        codigo = input("Inserir código de barras (0 para finalizar):\n").strip()
        if codigo == "0":
            print("\n=== Compra finalizada ===\n")
            break

        caminho_produto = os.path.join(pasta_produtos, f"{codigo}.txt")
        try:
            with open(caminho_produto, "r", encoding="utf-8") as f:
                nome = f.readline().strip()
                estoque = int(f.readline().strip())
                preco = float(f.readline().strip())

            print(f"Nome: {nome} | Preço: R$ {preco:.2f}\n")
            itens_nomes.append(nome)
            itens_precos.append(preco)
            soma += preco

            with open(caminho_produto, "w", encoding="utf-8", newline="\n") as f:
                f.write(f"{nome}\n{max(0, estoque - 1)}\n{preco:.2f}")

        except FileNotFoundError:
            print("Produto não encontrado. Tente novamente.")
        except Exception as exc:
            print(f"Erro ao ler produto: {exc}")

    if not itens_nomes:
        print("Nenhum item adicionado.")
        return

    try:
        desconto = float(input("Desconto (0 caso não haja):\n").strip().replace(",", "."))
        desconto = max(0.0, min(desconto, soma))
    except ValueError:
        desconto = 0.0

    total = max(0.0, soma - desconto)

    inserir_cpf = input("\nDeseja inserir CPF na nota?\n1 - Sim | Outro - Pular\n").strip()
    cpf_bruto = None
    if inserir_cpf == "1":
        cpf_bruto = normalizar_cpf(input("Insira o CPF (11 dígitos):\n"))
        if cpf_bruto is None:
            print("CPF inválido; venda registrada como anônima.")

    cpf_txt = cpf_bruto if cpf_bruto else "Nao inserido"
    cpf_pdf = mascarar_cpf_cupom(cpf_bruto)
    data_venda = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    contador = 1
    while os.path.exists(os.path.join(pasta_compras, f"purchase{contador}.txt")) or os.path.exists(
        os.path.join(pasta_compras, f"purchase{contador}.pdf")
    ):
        contador += 1

    caminho_pdf = os.path.join(pasta_compras, f"purchase{contador}.pdf")
    caminho_txt = os.path.join(pasta_compras, f"purchase{contador}.txt")

    
    pdf = CupomFiscal(format=(80, 150))
    pdf.add_page()
    pdf.set_font("Arial", "", 9)
    pdf.cell(0, 5, _texto_pdf_seguro(f"CPF Cliente: {cpf_pdf}"), ln=True, align="L")
    pdf.cell(0, 5, "-" * 35, ln=True, align="C")

    pdf.set_font("Arial", "B", 9)
    pdf.cell(40, 5, "Item", border=0, ln=0, align="L")
    pdf.cell(20, 5, "Preco", border=0, ln=1, align="R")

    pdf.set_font("Arial", "", 9)
    for nome, preco in zip(itens_nomes, itens_precos):
        pdf.cell(40, 5, _texto_pdf_seguro(nome[:16]), ln=0, align="L")
        pdf.cell(20, 5, f"R$ {preco:.2f}", ln=1, align="R")

    pdf.cell(0, 5, "-" * 35, ln=True, align="C")
    pdf.set_font("Arial", "B", 9)
    pdf.cell(40, 5, "Desconto:", ln=0, align="L")
    pdf.cell(20, 5, f"R$ {desconto:.2f}", ln=1, align="R")
    pdf.cell(40, 5, "TOTAL:", ln=0, align="L")
    pdf.cell(20, 5, f"R$ {total:.2f}", ln=1, align="R")
    pdf.cell(0, 5, "-" * 35, ln=True, align="C")
    pdf.cell(0, 5, f"Data: {data_venda}", ln=True, align="C")
    pdf.output(caminho_pdf)

    
    with open(caminho_txt, "w", encoding="utf-8", newline="\n") as f_txt:
        f_txt.write(f"CPF: {cpf_txt}\n")
        for nome, preco in zip(itens_nomes, itens_precos):
            f_txt.write(f"{nome}\nPreco: {preco:.2f}\n")
        f_txt.write(f"Total: {total:.2f}\n")
        f_txt.write(f"Desconto: {desconto:.2f}\n")
        f_txt.write(f"Data: {data_venda}\n")

    print(f"\nTotal: R$ {total:.2f}")
    print(f"Documentos salvos em:\n PDF: {caminho_pdf}\n TXT: {caminho_txt}")

    imprimir = input("\nDeseja abrir o PDF para impressão?\n1 - Sim | Outro - Nova Compra\n").strip()
    if imprimir == "1" and hasattr(os, "startfile"):
        os.startfile(caminho_pdf)


if __name__ == "__main__":
    while True:
        registrar_compra()
