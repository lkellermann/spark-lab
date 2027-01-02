# Spark Lab

[![Última release](https://img.shields.io/github/v/release/lkellermann/spark-lab)](https://github.com/lkellermann/spark-lab/releases/latest)
[![Última candidata](https://img.shields.io/github/v/release/lkellermann/spark-lab?include_prereleases&filter=*-rc.*&label=candidate&color=orange)](https://github.com/lkellermann/spark-lab/releases)
[![Versão do Spark](https://img.shields.io/badge/dynamic/regex?url=https%3A%2F%2Fraw.githubusercontent.com%2Flkellermann%2Fspark-lab%2Fmain%2Fdocker%2FDockerfile&search=SPARK_VERSION%3D%28%5B0-9.%5D%2B%29&replace=%241&label=Spark&color=blue)](https://spark.apache.org/)
[![Versão do Delta Lake](https://img.shields.io/badge/dynamic/regex?url=https%3A%2F%2Fraw.githubusercontent.com%2Flkellermann%2Fspark-lab%2Fmain%2Fdocker%2Fpom.xml&search=%3Cdelta%5C.version%3E%28%5B0-9.%5D%2B%29%3C&replace=%241&label=Delta%20Lake&color=blue)](https://delta.io/)

[![CI](https://github.com/lkellermann/spark-lab/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/lkellermann/spark-lab/actions/workflows/ci.yml)
[![Scan da imagem](https://github.com/lkellermann/spark-lab/actions/workflows/image-scan.yml/badge.svg?branch=main)](https://github.com/lkellermann/spark-lab/actions/workflows/image-scan.yml)
[![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/lkellermann/spark-lab/badge)](https://scorecard.dev/viewer/?uri=github.com/lkellermann/spark-lab)

*[Read in English](README.md)*

Aprenda a encontrar e corrigir problemas de performance no Spark em um pequeno cluster que roda na sua própria máquina.

Cada experimento simula um pipeline com um problema. Você executa o problema, procura a causa na Spark UI, tenta uma correção e depois compara com as soluções. A Spark UI é a página em que o Spark mostra o que um job fez. O cluster usa Spark e Delta Lake no Docker, então não há custos de cloud.

É para quem trabalha com engenharia de dados, escreve jobs Spark e quer praticar como descobrir por que um deles está lento. Os dados são gerados e os jobs são curtos de propósito, porque o objetivo é o diagnóstico, e não as transformações. Se você usa o Databricks, [Onde olhar](#onde-olhar) mostra onde cada coisa fica aqui.

**[Como começar](#como-começar)** · [Experimentos](#resolva-um-experimento) · [Comandos](#comandos) · [Onde olhar](#onde-olhar) · [Atualize ou remova](#gerencie-o-lab) · [Contribua](#contribua)

## Como começar

### 1. Confira do que você precisa

| Você precisa de | Detalhes |
|---|---|
| Docker | [Docker Engine](https://docs.docker.com/engine/install/) e [Docker Compose](https://docs.docker.com/compose/), com pelo menos 2 CPUs e 4 GB de memória. O [tamanho](#escolha-um-tamanho) padrão precisa de 8 CPUs e 16 GB só para o Docker, então use o `small` se o seu computador tiver 16 GB no total. No Mac, use o [Docker Desktop](https://docs.docker.com/desktop/setup/install/mac-install/), que já tem os dois, ou o [Colima](https://github.com/abiosoft/colima) |
| [Task](https://taskfile.dev/) | Um executor de tarefas (alternativa ao Make), para os comandos do lab. No Mac, instale-o com `brew install go-task` |
| [Git](https://git-scm.com/downloads) | O `task up` usa o Git mesmo se você não clonar o repositório |
| Espaço livre em disco | Cerca de 15 GB: 5 GB para as imagens e até 7 GB para os dados de todos os experimentos, ou 10 GB no [tamanho](#escolha-um-tamanho) `large` |
| Portas livres | 3000, 9090 e 18080 |
| Sistema | macOS ou Linux. Ainda não testamos no Windows, mas o lab pode funcionar no [WSL 2](https://learn.microsoft.com/windows/wsl/install). Se você testar, [conte como foi](../../issues) |

> [!TIP]
> **Com o Colima,** instale também o Docker e o Compose com `brew install docker docker-compose`, e siga o aviso do Homebrew sobre `cliPluginsExtraDirs`. Depois inicie-o com as CPUs e a memória do seu [tamanho](#escolha-um-tamanho), como `colima start --cpus 4 --memory 8` para o `small`, porque por padrão ele só usa 2 CPUs e 2 GB. Se ele já estiver rodando, execute `colima stop` antes.
>
> **Com o Docker Desktop,** ajuste as CPUs e a memória nas configurações dele.

### 2. Baixe o lab

> [!IMPORTANT]
> Use uma pasta que o Docker consiga ver, como uma dentro da sua pasta de usuário.

Baixe a [última release](../../releases/latest), que vem em uma pasta com a versão no nome, e entre nela. Você também pode [usar o Git ou outra versão](#outras-formas-de-baixar-o-lab):

```sh
curl -fsSL https://github.com/lkellermann/spark-lab/releases/latest/download/spark-lab.tar.gz | tar -xz
cd spark-lab-*
```

### 3. Execute o seu primeiro experimento

Inicie o cluster. Na primeira vez, isso baixa duas imagens: a do Spark (cerca de 530 MB) e a do [Grafana](docs/monitoring.pt-br.md) (cerca de 1 GB). Se o Docker tiver menos de 16 GB de memória, use um [tamanho menor](#escolha-um-tamanho), como `task up SIZE=small`:

```sh
task up
```

Depois execute o job com o problema. A primeira execução também gera os dados dele:

```sh
task run EXP=spill-sort
```

Quando terminar, abra o link `Spark UI afterwards` que está abaixo de `spill-sort / problem`. O outro link só funciona durante a execução, e `spill-sort / setup` só gera os dados.

Agora abra o [spill-sort](experiments/spill-sort), em inglês, que descreve o incidente e o que procurar. A parte "Run it" você já fez. Deixe o `SOLUTION.md` dele para o final, porque ele tem as respostas. Quando terminar, pare o cluster com `task down`.

### Escolha um tamanho

O cluster tem quatro tamanhos, para um Docker com recursos diferentes. Para usar outro, execute `task up SIZE=<nome>`. O driver planeja o trabalho, e os workers o executam, dividido em tasks:

| Tamanho | O Docker precisa de | Driver | Workers | O Spark executa |
|---|---|---|---|---|
| `xsmall` | 2 CPUs, 4 GB | 1,75 CPU, 3 GB | Nenhum: o driver faz o trabalho deles | 1 task por vez |
| `small` | 4 CPUs, 8 GB | 0,5 CPU, 1 GB | 2, com 1,25 CPU e 2,625 GB cada | 2 tasks por vez |
| `medium` (padrão) | 8 CPUs, 16 GB | 1 CPU, 1 GB | 2, com 3 CPUs e 7 GB cada | 6 tasks por vez |
| `large` | 12 CPUs, 24 GB | 1 CPU, 1 GB | 3, com 3,33 CPUs e 7,33 GB cada | 9 tasks por vez |

Todo experimento funciona em todos os tamanhos. A quantidade de dados muda com o tamanho, então o problema aparece em todos eles. Depois que você muda o tamanho, a próxima execução de cada experimento gera os dados dele de novo. O `SOLUTION.md` de cada um, em inglês, tem os números dele em todos os tamanhos.

As CPUs e a memória de cada tamanho estão em [docker/config](docker/config), com um arquivo para cada. O número de linhas está no `rows.conf` de cada experimento.

## Resolva um experimento

Escolha um pelo problema relatado:

| Experimento | O que foi relatado |
|---|---|
| [spill-sort](experiments/spill-sort) | A exportação diária fica mais lenta a cada semana |
| [cache-memory](experiments/cache-memory) | Colocamos a tabela em cache, e os relatórios ficaram mais lentos |
| [data-layout](experiments/data-layout) | Um dashboard é rápido, o outro lê a tabela inteira |
| [partition-pruning](experiments/partition-pruning) | O relatório de fevereiro lê o ano inteiro |
| [useless-distinct](experiments/useless-distinct) | Copiar uma tabela demora muito mais do que lê-la |
| [vectored-reads](experiments/vectored-reads) | O job lê milhões de linhas, mas o Spark diz que quase não leu dados |

Depois:

1. **Leia** o `README.md` do experimento. Ele descreve o incidente e faz perguntas que a Spark UI pode responder. Os textos dos experimentos estão em inglês.
2. **Execute** o problema com `task run EXP=<nome>`.
3. **Investigue** na Spark UI, pelos links que a execução mostra, para encontrar o stage lento e o que ele faz. Depois veja o [Grafana](docs/monitoring.pt-br.md#leia-os-gráficos), que mostra como a execução usou a CPU, a memória e o disco ao longo do tempo.
4. **Corrija** em `problem.py` ou `compute.conf`, execute de novo e compare as duas execuções no [History Server](http://localhost:18080), que guarda a Spark UI de cada execução finalizada.
5. **Compare** com as soluções. Execute-as com `STEP` e deixe o `SOLUTION.md` para o final, porque ele tem as respostas. Os seus tempos serão diferentes, veja [como comparar os seus números](experiments/README.md#compare-your-numbers), em inglês.

### Comandos

#### Experimentos

| Comando | O que faz |
|---|---|
| `task list` | Lista os experimentos |
| `task run EXP=<nome>` | Executa o problema, gerando os dados se necessário |
| `task run EXP=<nome> STEP=<arquivo sem .py>` | Executa outra etapa, como uma solução |
| `task run EXP=<nome> HOLD=true` | Mantém a aplicação ativa até você pressionar Enter |
| `task clean EXP=<nome>` | Apaga os dados de um experimento |
| `task sql` | Abre a [linha de comando do SQL](#use-sql) |

#### Cluster

| Comando | O que faz |
|---|---|
| `task up` | Inicia o cluster, no tamanho `medium`. Você pode combinar as opções abaixo, como `task up SIZE=small MONITORING=false` |
| `task up SIZE=small` | Inicia o cluster em [outro tamanho](#escolha-um-tamanho): `xsmall`, `small`, `medium` ou `large` |
| `task up MONITORING=false` | Inicia o cluster sem o [Grafana](docs/monitoring.pt-br.md) |
| `task up VERSION=1.0.0` | Inicia o cluster com a imagem de uma [versão publicada](../../releases). O próximo `task up` volta para a de sempre |
| `task down` | Desliga o cluster e mantém os dados, os logs e as métricas |

### Use SQL

O `task sql` abre a linha de comando do Spark SQL. Termine cada consulta com `;`. Para executar uma consulta só, como uma que lê os dados de um experimento pelo caminho:

```bash
task sql -- 'SELECT count(*) FROM parquet.`/opt/spark/data/spill-sort/events`'
```

- **Tabelas:** as que você cria com um nome ficam em `data/warehouse`.
- **Uma de cada vez:** o cluster executa uma aplicação por vez. Enquanto uma sessão está aberta, o `task run` avisa que está esperando e começa quando você sai da sessão.
- **Saia com `exit;`:** fechar o terminal não encerra a sessão. Se isso acontecer, o `task sql` pergunta se você quer encerrá-la.

## Onde olhar

| Para ver | Abra | No Databricks |
|---|---|---|
| Uma aplicação em execução | O link "Spark UI while it runs", mostrado pelo `task run` | Spark UI |
| Uma aplicação finalizada | [History Server](http://localhost:18080) | Spark UI |
| Os workers e as aplicações do cluster | [Spark Master UI](http://localhost:9090) | Página Compute |
| CPU, memória, a JVM e as tasks ao longo do tempo | [Grafana](http://localhost:3000) | Aba Metrics |
| Os logs completos do driver e dos executors | A pasta [`executor-logs`](docs/monitoring.pt-br.md#leia-os-logs) | Aba Driver logs |

O link de uma aplicação em execução para de funcionar quando ela termina. Se isso acontecer antes de você abri-lo, use `HOLD=true` ou o History Server, que mostra uma execução alguns segundos depois do fim dela.

O Grafana inicia junto com o cluster. Para deixá-lo de fora, use `task up MONITORING=false`. Veja [como ler os gráficos dele e os logs](docs/monitoring.pt-br.md), e [quanto ele custa](docs/monitoring.pt-br.md#quanto-custa).

**Se você conhece o Databricks,** `problem.py` e as outras etapas são notebooks, no formato de código-fonte do Databricks. O `compute.conf` é o Spark config do cluster, e o `<etapa>.conf` é o de uma única etapa. O número de linhas também é uma configuração do Spark: `spark.lab.rows`, com o valor do `rows.conf`.

## Gerencie o lab

### Outras formas de baixar o lab

**Com o Git,** que torna mais fácil desfazer as suas mudanças. O código pode ser mais novo do que a última release e, nesse caso, o primeiro `task up` cria a imagem e baixa cerca de 1,8 GB:

```sh
git clone https://github.com/lkellermann/spark-lab.git
cd spark-lab
```

**A última [candidata](../../releases),** para testar a próxima versão antes do lançamento. Entre na pasta dela e inicie-a com a versão dela, como `task up VERSION=1.0.0-rc.4`. Sem o `VERSION`, o `task up` cria a imagem:

```sh
url=$(curl -fsSL https://api.github.com/repos/lkellermann/spark-lab/releases | grep -o 'https://[^"]*-rc\.[0-9]*/spark-lab\.tar\.gz' | head -1)
curl -fsSL "$url" | tar -xz
```

**Uma [versão](../../releases) específica,** com o número dela no endereço:

```sh
curl -fsSL https://github.com/lkellermann/spark-lab/releases/download/v1.0.0/spark-lab.tar.gz | tar -xz
cd spark-lab-1.0.0
```

### Atualize ou remova o lab

**Para atualizar,** baixe a última release de novo e entre na pasta nova pelo nome completo, como `cd spark-lab-1.1.0`. Com duas versões, `cd spark-lab-*` falha ou abre a antiga. Cada versão tem a sua própria pasta, com os seus próprios dados e logs, então apague a antiga quando não precisar mais dela. Se você já tiver essa versão, o comando substitui as suas mudanças nos arquivos dela.

**Para liberar espaço em disco,** apague os dados de um experimento com `task clean EXP=<nome>`, com o cluster rodando. O `data-layout` é o que mais cresce, porque cada execução das soluções dele acrescenta arquivos.

**Para remover o lab,** execute `task down` e `docker volume rm spark-lab_monitoring-data`, e apague a pasta dele. No Linux, isso exige `sudo`, porque os containers criam arquivos como root. Depois apague as imagens, que o `docker images` mostra como `ghcr.io/lkellermann/spark-lab`, `spark-lab-base` e `grafana/otel-lgtm`.

## Contribua

Relatos, ideias, correções e novos experimentos são bem-vindos. O [CONTRIBUTING.pt-br.md](CONTRIBUTING.pt-br.md) explica como enviá-los. Para uma vulnerabilidade, siga o [SECURITY.md](SECURITY.md), em inglês, em vez de abrir uma issue.

Para atualizar as dependências ou publicar uma versão, veja [docs/maintaining.pt-br.md](docs/maintaining.pt-br.md).

## Licença e créditos

Copyright 2024-2026 Leandro Kellermann de Oliveira. Licenciado sob a [Apache License 2.0](LICENSE) (texto em inglês). A imagem também tem o Spark, o Delta Lake e outros softwares, cada um com a sua própria licença.

A primeira versão do cluster foi baseada no artigo [Setting up a Spark standalone cluster on Docker in layman terms](https://medium.com/@MarinAgli1/setting-up-a-spark-standalone-cluster-on-docker-in-layman-terms-8cbdc9fdd14b), em inglês.
