
import os
from config_seguranca import obter_caminhos


def adicionar_produto() -> None:
    print("===============")
    print("======= Novo Produto =======")
    print('Atenção: Não utilizar "0" como código de barras.\n')

    pasta_produtos = obter_caminhos()["bronze_produtos"]
    os.makedirs(pasta_produtos, exist_ok=True)

    codigo = input("Insira o código de barras:\n").strip()
    if not codigo or codigo == "0" or any(sep in codigo for sep in ("/", "\\", "..")):
        print("Código de barras inválido.")
        return

    caminho_arquivo = os.path.join(pasta_produtos, f"{codigo}.txt")
    if os.path.exists(caminho_arquivo):
        print("\nJá existe um produto cadastrado com este código de barras.\n")
        return

    nome = input("Nome do Produto:\n").strip()
    try:
        quantidade = int(input("Insira a Quantidade Inicial:\n").strip())
        preco = float(input("Preço Inicial:\n").strip().replace(",", "."))
    except ValueError:
        print("Quantidade ou preço inválido. Operação cancelada.")
        return

    conteudo = f"{nome}\n{quantidade}\n{preco:.2f}"
    with open(caminho_arquivo, "x", encoding="utf-8", newline="\n") as arquivo:
        arquivo.write(conteudo)

    print("\n==== Produto adicionado ====")
    with open(caminho_arquivo, "r", encoding="utf-8") as arquivo:
        print(arquivo.read())
    print("==== Execução encerrada ====\n")


def main() -> None:
    while True:
        opcao = input("Continuar?\n1 - Novo Produto | Outro - Encerrar\n").strip()
        if opcao == "1":
            adicionar_produto()
        else:
            break


if __name__ == "__main__":
    main()
