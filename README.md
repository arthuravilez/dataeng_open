# Pipeline de Vendas - Projeto de Engenharia de Dados

Este projeto implementa um pipeline de dados para processar informações de vendas em diferentes camadas (raw, silver e gold), utilizando Python, PostgreSQL, MinIO e Apache Superset para visualização.

## Estrutura do Projeto

```
├── dags/
│   └── pipeline_vendas.py    # Pipeline principal
├── data/
│   └── raw/
│       └── vendas.csv        # Dados brutos de vendas
├── sql/
│   ├── create_silver_table.sql   # Transformação para camada silver
│   └── create_gold_table.sql     # Transformação para camada gold
├── docker-compose.yml        # Configuração dos serviços
└── requirements.txt          # Dependências Python
```

## Ferramentas Utilizadas

- **Python**: Linguagem principal para processamento de dados
- **Prefect**: Orquestração do pipeline
- **PostgreSQL**: Armazenamento das camadas silver e gold
- **MinIO**: Armazenamento da camada raw (similar ao S3)
- **Apache Superset**: Visualização e análise dos dados
- **Docker**: Containerização dos serviços

## Configuração Inicial

### 1. Pré-requisitos

- Python 3.x
- Docker e Docker Compose
- WSL (se estiver usando Windows)
- Visual Studio Code

### 2. Iniciando o Ambiente de Desenvolvimento

1. Abra o projeto no VS Code:
   ```bash
   code .
   ```

2. No VS Code, abra um terminal (Terminal -> New Terminal) e execute:
   ```bash
   # Inicia todos os serviços necessários
   docker-compose up -d
   
   # Verifique se todos os containers estão rodando
   docker-compose ps
   ```

3. Aguarde todos os serviços iniciarem (pode levar alguns minutos na primeira vez)
   - PostgreSQL: deve mostrar "healthy"
   - MinIO: deve mostrar "(healthy)"
   - Superset: deve mostrar "healthy"

4. Prepare o ambiente Python:
   ```bash
   # Cria e ativa o ambiente virtual
   python3 -m venv .venv
   source .venv/bin/activate  # No Windows: .venv\Scripts\activate

   # Instala as dependências
   pip install -r requirements.txt
   ```

### 3. Encerrando o Ambiente

Quando terminar o desenvolvimento, siga estes passos para encerrar corretamente:

1. Desative o ambiente virtual Python:
   ```bash
   deactivate
   ```

2. Pare os containers Docker:
   ```bash
   # Para manter os dados para o próximo uso
   docker-compose stop

   # OU, para remover todos os dados
   docker-compose down -v
   ```

Observações:
- Use `docker-compose stop` se quiser manter os dados para a próxima sessão
- Use `docker-compose down -v` se quiser limpar tudo e começar do zero na próxima vez
- Os dados do PostgreSQL e MinIO são persistidos em volumes Docker, então sobrevivem ao `stop` mas são removidos com `down -v`

### 4. Configuração do Ambiente

1. Clone o repositório e entre na pasta do projeto

2. Crie um ambiente virtual Python:
   ```bash
   python3 -m venv .venv
   source .venv/bin/activate
   ```

3. Instale as dependências:
   ```bash
   pip install -r requirements.txt
   ```

4. Inicie os serviços com Docker Compose:
   ```bash
   docker-compose up -d
   ```

### 3. Configurando os Serviços

#### MinIO (Armazenamento Raw)
1. Acesse: http://localhost:9001
   - Usuário: minioadmin
   - Senha: minioadmin
2. Crie um bucket chamado `raw-data`
3. Faça upload do arquivo `vendas.csv` para o bucket

#### PostgreSQL (Camadas Silver e Gold)
Acesse usando um cliente SQL (DBeaver, pgAdmin, etc) ou terminal:
```bash
docker exec -it postgres psql -U postgres
```
Credenciais:
- Host: localhost
- Porta: 5432
- Usuário: postgres
- Senha: postgres
- Database: postgres

## Executando o Pipeline

1. Certifique-se que o ambiente está preparado:
   ```bash
   # Verifique se os serviços estão rodando
   docker-compose ps

   # Se algum serviço estiver parado, inicie com
   docker-compose start

   # Verifique se o ambiente virtual está ativado (deve ver (.venv) no terminal)
   # Se não estiver, ative com:
   source .venv/bin/activate  # No Windows: .venv\Scripts\activate
   ```

2. Execute o pipeline:
   ```bash
   python dags/pipeline_vendas.py
   ```

3. O pipeline executa automaticamente:
   - Lê dados do MinIO (raw)
   - Carrega em `raw_vendas` no PostgreSQL
   - Cria `silver_vendas` com dados limpos
   - Cria `gold_vendas_resumo` com agregações

## Verificando os Resultados

### No PostgreSQL
```sql
-- Visualizar dados brutos
SELECT * FROM raw_vendas;

-- Visualizar dados limpos
SELECT * FROM silver_vendas;

-- Visualizar agregações
SELECT * FROM gold_vendas_resumo
ORDER BY ano_venda, mes_venda;
```

### No Apache Superset

1. Primeiro acesso ao Superset:
   ```bash
   # Inicializar o banco de dados
   docker exec -it superset superset db upgrade
   
   # Criar usuário admin
   docker exec -it superset superset fab create-admin \
       --username admin \
       --firstname Superset \
       --lastname Admin \
       --email admin@superset.com \
       --password admin
   
   # Inicializar
   docker exec -it superset superset init
   ```

2. Acesse: http://localhost:8088
   - Usuário: admin
   - Senha: admin
   
   Se houver problemas com o login, redefina a senha:
   ```bash
   docker exec -it superset superset fab reset-password \
       --username admin \
       --password admin
   ```

3. Configure a conexão com PostgreSQL:
   - Menu: Data → Databases → + Database
   - Dados da conexão:
     ```
     HOST: postgres
     PORT: 5432
     DATABASE: postgres
     USERNAME: postgres
     PASSWORD: postgres
     ```

3. Crie visualizações usando as tabelas:
   - `silver_vendas`: dados detalhados
   - `gold_vendas_resumo`: dados agregados

## Estrutura dos Dados

### 1. Camada Raw (raw_vendas)
```sql
id_venda      INTEGER,
id_produto    VARCHAR(10),
data_venda    DATE,
preco_unitario DECIMAL(10,2),
quantidade    INTEGER,
regiao        VARCHAR(50)
```

### 2. Camada Silver (silver_vendas)
- Mesma estrutura da raw
- Filtrada: apenas quantidade > 0

### 3. Camada Gold (gold_vendas_resumo)
```sql
ano_venda     INTEGER,
mes_venda     INTEGER,
regiao        VARCHAR(50),
receita_total DECIMAL,
total_vendas  INTEGER
```

## Versionamento com Git e GitHub

### Configuração Inicial do Git

1. Inicialize o repositório Git (se ainda não existir):
   ```bash
   git init
   ```

2. Configure suas credenciais Git (se ainda não configurado):
   ```bash
   git config --global user.name "Seu Nome"
   git config --global user.email "seu.email@exemplo.com"
   ```

### Enviando para o GitHub

1. Crie um novo repositório no GitHub (não inicialize com README)

2. Conecte seu repositório local ao GitHub:
   ```bash
   git remote add origin https://github.com/seu-usuario/nome-do-repositorio.git
   ```

3. Adicione os arquivos e faça o primeiro commit:
   ```bash
   # Adiciona todos os arquivos, respeitando o .gitignore
   git add .

   # Cria o commit inicial
   git commit -m "Commit inicial: Pipeline de vendas com Python, PostgreSQL e MinIO"

   # Envia para o GitHub
   git push -u origin main
   ```

### Atualizando o Projeto

1. Antes de começar novas alterações:
   ```bash
   # Atualiza seu repositório local
   git pull origin main
   ```

2. Após fazer alterações:
   ```bash
   # Verifica o status das alterações
   git status

   # Adiciona as alterações
   git add .

   # Cria um commit com mensagem descritiva
   git commit -m "Descrição clara das alterações realizadas"

   # Envia para o GitHub
   git push origin main
   ```

### Boas Práticas

1. Commits:
   - Faça commits frequentes e pequenos
   - Use mensagens claras e descritivas
   - Prefira commits em inglês (padrão internacional)

2. Branches:
   - Crie branches para novas funcionalidades:
     ```bash
     git checkout -b nome-da-feature
     ```
   - Após testar, faça merge com main:
     ```bash
     git checkout main
     git merge nome-da-feature
     ```

3. Proteção de Dados:
   - Nunca commit credenciais ou arquivos sensíveis
   - Mantenha o .gitignore atualizado
   - Verifique os arquivos antes do commit com `git status`

## Troubleshooting

Se encontrar problemas:

1. Verifique status dos containers:
   ```bash
   docker-compose ps
   ```

2. Verifique logs:
   ```bash
   docker logs postgres
   docker logs minio
   docker logs superset
   ```

3. Problemas com Superset:
   - Se não conseguir fazer login, use o comando para redefinir a senha
   - Se persistir, reinicie o container: `docker restart superset`
   - Em último caso, recrie o container:
     ```bash
     docker-compose down -v  # Remove containers e volumes
     docker-compose up -d    # Recria os containers
     ```
   - Siga novamente os passos de inicialização do Superset

4. Certifique-se que:
   - Ambiente virtual está ativado
   - Todas as dependências foram instaladas
   - Serviços Docker estão rodando
   - Arquivo vendas.csv está no bucket do MinIO
# dataeng_open
