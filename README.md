# Pipeline de Dados em Arquitetura de Medalhões para PDV de Baixo Custo

Repositório oficial do Trabalho de Conclusão de Curso (Ciência da Computação -- Centro Universitário Carioca / UniCarioca, 2026).

**Artigo:** *Pipeline de dados em Arquitetura de Medalhões para um sistema de ponto de venda de baixo custo: implementação com PySpark e MySQL*  
**Autor:** Bruno dos Santos Martins  
**Orientadora:** Prof.ª Ana Carolina Carius

---

## Visão Geral da Arquitetura

O projeto implementa um pipeline analítico local e de baixo custo estruturado nas três camadas da Arquitetura de Medalhões:

1. **Camada Bronze (`pipeline_refatorado/1AdicionarProduto.py`, `1EstoqueModificar.py`, `1Compras2.py`):** Ponto de venda (PDV) em Python puro com persistência de produtos e transações em arquivos `.txt` posicionais padronizados em **UTF-8** e emissão de cupons em `.pdf` com CPF mascarado (`***.***.***-XX`).
2. **Camada Prata (`pipeline_refatorado/2Query.py`):** Transformação em lote via **Apache PySpark** em uma única `SparkSession`, com leitura integral em UTF-8 (`wholetext=True`), saneamento por expressões regulares, descarte de registros malformados e **pseudonimização determinística de CPF via SHA-256 + salt** (LGPD) antes da materialização dos arquivos `.csv`.
3. **Camada Ouro (`pipeline_refatorado/schema_gold.sql`, `2Query.py`):** Persistência relacional normalizada em **MySQL** (`utf8mb4`) em cinco tabelas (`Customers`, `Products`, `Orders`, `Payments` e `Orderdetails`), carga via Pandas com *upsert* idempotente e exclusão sincronizada nas três camadas.
4. **Consumo e Aprendizado de Máquina (`2Query.py`, `2LinearReg.py`):** Interface gráfica desktop desacoplada em **CustomTkinter** (*DQL -- Data Exhibit*) com consultas SQL parametrizadas, preservação de vendas anônimas via `LEFT JOIN` (com filtro dedicado para clientes identificados) e previsão de faturamento diário por **Regressão Linear Simples** (Scikit-learn) com restrição de não negatividade $\max(0, \hat{y})$.

---

## Estrutura do Repositório

```text
FinalPaperOnPipeline/
├── .env.example                                  # Modelo de variáveis de ambiente (MySQL, salt LGPD e caminhos)
├── .gitignore                                    # Regras de exclusão (.env, venv, caches e saídas temporárias)
├── LICENSE                                       # Licença MIT
├── README.md                                     # Documentação de instalação e reprodução
├── requirements.txt                              # Dependências Python (com pandas<3.0.0 para PySpark 4.x)
├── pipeline_refatorado/
│   ├── schema_gold.sql                           # DDL MySQL normalizado (5 tabelas em utf8mb4)
│   ├── config_seguranca.py                       # Leitura via os.getenv e utilitários de pseudonimização LGPD
│   ├── 1AdicionarProduto.py                      # Cadastro de produtos (Camada Bronze, UTF-8)
│   ├── 1EstoqueModificar.py                      # Atualização de produtos e estoque (Camada Bronze, UTF-8)
│   ├── 1Compras2.py                              # Registro de vendas (TXT UTF-8 + PDF mascarado)
│   ├── 2Query.py                                 # Pipeline Bronze -> Prata -> Ouro e interface DQL - Data Exhibit
│   └── 2LinearReg.py                             # Consulta e previsão diária com validação temporal e max(0, y_hat)
├── experimentos/
│   └── experimentos_tcc.py                       # Script reprodutível (SEED = 42) de métricas e gráficos SBC
└── resultados_referencia/
    └── resultados_producao_win10.json            # Saída JSON registrada em produção (PySpark + MySQL)
```

---

## Requisitos do Ambiente

* **Python 3.12** (recomendado em ambiente virtual `venv`)
* **JDK 11 ou 17** com `JAVA_HOME` configurado (necessário para o Apache PySpark)
* **Hadoop 3.x (`winutils.exe`)** no Windows, com `HADOOP_HOME` configurado (ex.: `C:\hadoop`)
* **MySQL Server 8.0+** (necessário para execução do pipeline completo e do modo `--modo producao`)

> **Ambiente de validação do artigo:** Windows 10 (64 bits), AMD Ryzen 7 5700X, 32 GB RAM, Python 3.12 (`venv`), JDK 11/17, Hadoop 3.x, PySpark e MySQL local.

---

## Instalação e Configuração

### 1. Clonar o repositório e criar o ambiente virtual

**Windows (PowerShell):**
```powershell
git clone https://github.com/BrunoM29/FinalPaperOnPipeline.git
cd FinalPaperOnPipeline
python -m venv venv
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
.\venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

**Linux:**
```bash
git clone https://github.com/BrunoM29/FinalPaperOnPipeline.git
cd FinalPaperOnPipeline
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

### 2. Configurar variáveis de ambiente (`.env`)

Crie o arquivo `.env` na raiz do repositório a partir do modelo e preencha suas credenciais locais e um `CPF_HASH_SALT` secreto:

```powershell
Copy-Item .\.env.example .\.env
```

*(No Linux: `cp .env.example .env`.)*

> **Segurança:** Nunca faça commit do arquivo `.env`. Ele já está bloqueado no `.gitignore`.

### 3. Criar o banco de dados na Camada Ouro (MySQL)

No cliente interativo do MySQL (`mysql -u root -p --default-character-set=utf8mb4`) ou no MySQL Workbench, execute o script `pipeline_refatorado/schema_gold.sql`:

```sql
SOURCE C:/caminho/para/FinalPaperOnPipeline/pipeline_refatorado/schema_gold.sql
```

---

## Execução do Pipeline Operacional (PDV + Prata + Ouro + BI)

A partir da raiz do repositório, com o `venv` ativo:

1. **Cadastrar produtos (Camada Bronze):**
   ```powershell
   python .\pipeline_refatorado\1AdicionarProduto.py
   ```
2. **Registrar compras (Camada Bronze):**
   ```powershell
   python .\pipeline_refatorado\1Compras2.py
   ```
3. **Executar Bronze -> Prata (PySpark) -> Ouro (MySQL) e abrir o painel DQL:**
   ```powershell
   python .\pipeline_refatorado\2Query.py
   ```
4. **Executar a interface de previsão de faturamento:**
   ```powershell
   python .\pipeline_refatorado\2LinearReg.py
   ```

---

## Reprodução dos Experimentos do Artigo (`SEED = 42`)

O script `experimentos/experimentos_tcc.py` gera um conjunto sintético documentado de 90 dias (30 produtos brasileiros, 2.295 compras válidas, 5 arquivos corrompidos injetados e 40% de vendas anônimas), executa as auditorias de codificação, LGPD, `LEFT JOIN` e idempotência, avalia a Regressão Linear em divisão temporal (75 dias treino / 15 dias teste) frente aos *baselines* de média histórica e dia anterior, demonstra a correção $\max(0, \hat{y})$ em cenário de queda (45 dias) e exporta os três gráficos em fundo branco (300 DPI).

### Modo autocontido (sem necessidade de Spark/MySQL)

```powershell
python .\experimentos\experimentos_tcc.py --modo local --saida .\saidas_teste_local
```

### Modo produção (PySpark + MySQL reais -- utilizado no artigo)

> **Atenção:** O modo produção limpa as tabelas do banco configurado em `DB_NAME` antes de executar as três cargas consecutivas para garantir medições limpas e reprodutíveis.

**Windows (PowerShell):**
```powershell
$env:PYTHONPATH = ".\pipeline_refatorado"
python .\experimentos\experimentos_tcc.py --modo producao --saida .\saidas_producao
```

**Linux:**
```bash
PYTHONPATH=./pipeline_refatorado python ./experimentos/experimentos_tcc.py --modo producao --saida ./saidas_producao
```

---

## Resumo dos Resultados Medidos em Produção (PySpark + MySQL)

Os números abaixo correspondem ao arquivo `resultados_referencia/resultados_producao_win10.json`:

| Indicador | Resultado Medido |
| :--- | :--- |
| Erros de encoding (Produtos: heterogêneo -> UTF-8) | 70,00% (21/30) -> **0,00% (0/30)** |
| Erros de encoding (Compras: heterogêneo -> UTF-8) | 94,68% (2.173/2.295) -> **0,00% (0/2.295)** |
| Saneamento Bronze -> Prata | 5/5 arquivos corrompidos descartados sem falha |
| Exposição de CPF na Prata e Ouro (LGPD) | **0 CPFs em texto claro** (345 clientes em SHA-256 + salt) |
| Cobertura de faturamento (`INNER JOIN` -> `LEFT JOIN`) | 60,00% (R$ 36.819,81) -> **100,00% (R$ 61.368,55)** |
| Idempotência (3 cargas consecutivas no MySQL) | Invariante (30 produtos, 2.295 pedidos, 7.392 unidades) |
| Tempo total do ciclo (Prata + 1ª carga Ouro + DQL + ML) | **18,4403 s** (PySpark: 16,1012 s; MySQL: 2,2699 s) |
| MAE no teste temporal (15 dias) -- Regressão Linear | **R$ 132,18** (-33,14% vs. Média; -42,24% vs. Dia Anterior) |
| Tendência de queda -- Redução de MAE com $\max(0, \hat{y})$ | R$ 137,52 -> **R$ 32,95 (-76,04%)**, 0 previsões negativas |

---

## Licença

Distribuído sob a licença MIT. Consulte o arquivo `LICENSE` para mais detalhes.
