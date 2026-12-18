
import os
from config_seguranca import obter_caminhos


def modificar_produto() -> None:
    pasta_produtos = obter_caminhos()["bronze_produtos"]
    os.makedirs(pasta_produtos, exist_ok=True)

    codigo = input("Insira o código de barras:\n").strip()
    caminho_arquivo = os.path.join(pasta_produtos, f"{codigo}.txt")

    nome = input("Nome do Produto:\n").strip()
    try:
        quantidade = int(input("Insira a Quantidade do Produto:\n").strip())
        preco = float(input("Preço:\n").strip().replace(",", "."))
    except ValueError:
        print("Quantidade ou preço inválido.")
        return

    with open(caminho_arquivo, "w", encoding="utf-8", newline="\n") as arquivo:
        arquivo.write(f"{nome}\n{quantidade}\n{preco:.2f}")
    print("Produto atualizado com sucesso.\n")


def atualizar_estoque() -> None:
    pasta_produtos = obter_caminhos()["bronze_produtos"]
    codigo = input("Insira o código de barras:\n").strip()
    caminho_arquivo = os.path.join(pasta_produtos, f"{codigo}.txt")

    try:
        with open(caminho_arquivo, "r", encoding="utf-8") as arquivo:
            linhas = [linha.strip() for linha in arquivo.readlines()]
        if len(linhas) < 3:
            print("Arquivo de produto malformado.")
            return
        nome, estoque_atual, preco = linhas[0], linhas[1], linhas[2]
    except FileNotFoundError:
        print("Produto não encontrado.")
        return

    print(f"Produto: {nome} | Quantidade atual: {estoque_atual}")
    try:
        nova_qtd = int(
            input(
                "Insira a nova quantidade final em estoque:\n"
                "(Este valor substitui a quantidade atual)\n"
            ).strip()
        )
    except ValueError:
        print("Quantidade inválida.")
        return

    with open(caminho_arquivo, "w", encoding="utf-8", newline="\n") as arquivo:
        arquivo.write(f"{nome}\n{nova_qtd}\n{preco}")
    print("Estoque atualizado com sucesso.\n")


def main() -> None:
    while True:
        opcao = input(
            "=== Modificar Produto ou Atualizar Estoque ===\n"
            "1 - Modificar Produto | 2 - Atualizar Estoque | Outro - Sair\n"
        ).strip()
        if opcao == "1":
            modificar_produto()
        elif opcao == "2":
            atualizar_estoque()
        else:
            break


if __name__ == "__main__":
    main()
