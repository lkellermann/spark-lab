# Spark Lab

[![CI](https://github.com/lkellermann/spark-lab/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/lkellermann/spark-lab/actions/workflows/ci.yml)
[![Scan da imagem](https://github.com/lkellermann/spark-lab/actions/workflows/image-scan.yml/badge.svg?branch=main)](https://github.com/lkellermann/spark-lab/actions/workflows/image-scan.yml)
[![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/lkellermann/spark-lab/badge)](https://scorecard.dev/viewer/?uri=github.com/lkellermann/spark-lab)

*[Read in English](README.md)*

Aprenda a encontrar e corrigir problemas de performance no Spark em um pequeno cluster que roda na sua própria máquina.

Cada experimento simula um pipeline com um problema. Você o executa, procura a causa na Spark UI, tenta uma correção e depois compara com as soluções. O cluster usa `Spark 4.3.0` com `Delta Lake 4.5.0` no Docker, então não há custos de cloud.

Este repositório trata da análise de aplicações Spark. Ele **não** é um projeto de produto de dados, então não espere integrações, transformações complexas ou enriquecimento de dados.

## Como começar

Você precisa de:

- [Git](https://git-scm.com/downloads), que o `task up` usa mesmo se você não clonar o repositório
- [Docker Engine](https://docs.docker.com/engine/install/) e [Docker Compose](https://docs.docker.com/compose/), com cerca de 8 CPUs e 14 GB de memória para o Docker. No Mac, use o [Docker Desktop](https://docs.docker.com/desktop/setup/install/mac-install/) ou o [Colima](https://github.com/abiosoft/colima), e configure neles as CPUs e a memória
- Cerca de 15 GB livres em disco: 5 GB para as imagens e até 7 GB para os dados de todos os experimentos
- [Task](https://taskfile.dev/), um executor de tarefas (alternativa ao Make)
- De preferência, um sistema GNU/Linux ou outro do tipo Unix. Em outros sistemas, podem ser necessárias adaptações

Baixe o **Source code (zip)** da [última release](../../releases/latest), descompacte-o e abra um terminal na pasta dele:

```sh
task up                    # inicia o cluster
task list                  # lista os experimentos
task run EXP=spill-sort    # executa o problema, gerando os dados se necessário
task down                  # para o cluster
```

O primeiro `task up` demora mais, porque baixa a imagem do Spark, de cerca de 530 MB, e a do [Grafana](docs/monitoring.pt-br.md), de cerca de 1 GB. Se você mudar os arquivos de `docker/`, o próximo cria a imagem e baixa cerca de 1,8 GB.

- **Para atualizar,** baixe a nova release em outra pasta. Cada pasta tem os seus próprios dados e logs, então apague a antiga quando não precisar mais dela.
- **Para mudar o próprio lab,** clone o repositório. Veja o [CONTRIBUTING.pt-br.md](CONTRIBUTING.pt-br.md#proponha-uma-mudança).

## Resolva um experimento

Escolha um pelo problema relatado:

| Experimento | O que foi relatado |
|---|---|
| [spill-sort](experiments/spill-sort) | A exportação diária fica mais lenta a cada semana |
| [cache-memory](experiments/cache-memory) | Colocamos a tabela em cache, e os relatórios ficaram mais lentos |
| [data-layout](experiments/data-layout) | Um dashboard é rápido, o outro lê a tabela inteira |
| [partition-pruning](experiments/partition-pruning) | O relatório de fevereiro lê o ano inteiro |
| [useless-distinct](experiments/useless-distinct) | Copiar uma tabela demora muito mais do que lê-la |
| [vectored-reads](experiments/vectored-reads) | O job lê milhões de linhas, mas o Spark mostra quase nenhum dado |

Depois:

1. **Leia** o `README.md` do experimento. Ele descreve o incidente e faz perguntas que a Spark UI pode responder. Os textos dos experimentos estão em inglês.
2. **Execute** o problema com `task run EXP=<nome>`.
3. **Investigue** na Spark UI, pelos links que a execução mostra.
4. **Corrija** em `problem.py` ou `compute.conf`, execute de novo e compare as duas execuções no [History Server](http://localhost:18080).
5. **Compare** com as soluções. Execute-as com `STEP` e deixe o `SOLUTION.md` para o final, porque ele tem as respostas.

### Comandos

| Comando | O que faz |
|---|---|
| `task list` | Lista os experimentos |
| `task run EXP=<nome>` | Executa o problema, gerando os dados se necessário |
| `task run EXP=<nome> STEP=<arquivo sem .py>` | Executa outra etapa, como uma solução |
| `task run EXP=<nome> HOLD=true` | Mantém a aplicação ativa até você pressionar Enter |
| `task clean EXP=<nome>` | Apaga os dados de um experimento |
| `task sql` | Abre a [linha de comando do SQL](#use-sql) |
| `task up` | Inicia o cluster, com 2 workers de 4 cores e 4 GB cada |
| `task up WORKERS=3` | Inicia o cluster com mais workers |
| `task up MONITORING=false` | Inicia o cluster sem o [Grafana](docs/monitoring.pt-br.md) |
| `task up VERSION=1.0.0` | Inicia o cluster com a imagem de uma [versão publicada](../../releases), só desta vez |
| `task down` | Para o cluster e mantém os dados, os logs e as métricas |

### Use SQL

O `task sql` abre a linha de comando do Spark SQL. Termine cada consulta com `;`. Para executar uma consulta só, ou para ler os dados de um experimento pelo caminho:

```bash
task sql -- -e 'SELECT count(*) FROM delta.`/opt/spark/data/data-layout/incidents`'
```

- **Tabelas:** as que você cria com um nome ficam em `data/warehouse`.
- **Uma de cada vez:** só uma sessão pode ficar aberta. Ela usa todos os cores do cluster, então o `task run` espera até você sair dela.
- **Saia com `exit;`:** fechar o terminal não encerra a sessão. Se isso acontecer, o `task sql` oferece encerrá-la.

## Onde olhar

| Para ver | Abra |
|---|---|
| A Spark UI de uma aplicação em execução | O primeiro link mostrado pelo `task run` |
| A Spark UI de uma aplicação finalizada | History Server, <http://localhost:18080> |
| Os workers e as aplicações do cluster | Spark Master UI, <http://localhost:9090> |
| CPU, memória, a JVM e as tasks ao longo do tempo | [Grafana](docs/monitoring.pt-br.md), <http://localhost:3000> |
| Os logs completos do driver e dos executors | A pasta [`executor-logs`](docs/monitoring.pt-br.md#leia-os-logs) |

O primeiro link só funciona enquanto a aplicação está em execução. Se ela terminar antes de você abri-lo, use `HOLD=true` ou o History Server, que mostra uma execução alguns segundos depois do fim dela.

O Grafana inicia junto com o cluster. Ele usa cerca de 600 MB de memória e acrescenta cerca de 2 segundos a cada execução, então você pode deixá-lo de fora com `task up MONITORING=false`. Veja [como ler os gráficos dele e os logs](docs/monitoring.pt-br.md).

### Se você conhece o Databricks

| Databricks | Aqui |
|---|---|
| Página Compute | Spark Master UI |
| Spark UI de um cluster ativo | O primeiro link mostrado pelo `task run` |
| Spark UI de um job finalizado | History Server |
| Notebook | `problem.py` e as outras etapas, no formato de notebook do Databricks |
| Spark config do cluster | `compute.conf`, ou `<etapa>.conf` para uma única etapa |

## Contribua

Relatos, ideias, correções e novos experimentos são bem-vindos. O [CONTRIBUTING.pt-br.md](CONTRIBUTING.pt-br.md) explica como enviá-los. Para uma vulnerabilidade, siga o [SECURITY.md](SECURITY.md), em inglês, em vez de abrir uma issue.

Para atualizar as dependências ou publicar uma versão, veja [docs/maintaining.pt-br.md](docs/maintaining.pt-br.md).

## Sobre o projeto

- Os primeiros experimentos usavam um dataset de 24 GB e outro cluster. Eles estão na tag [`spark-apps-archive`](https://github.com/lkellermann/spark-lab/tree/spark-apps-archive/spark-apps).
- Referência: [Setting up a Spark standalone cluster on Docker in layman terms](https://medium.com/@MarinAgli1/setting-up-a-spark-standalone-cluster-on-docker-in-layman-terms-8cbdc9fdd14b)

## Licença

Copyright 2024-2026 Leandro Kellermann de Oliveira. Licenciado sob a [Apache License 2.0](LICENSE), em inglês. A imagem também tem o Spark, o Delta Lake e outros softwares, cada um com a sua própria licença.
