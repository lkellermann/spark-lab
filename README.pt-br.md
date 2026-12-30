# Spark Lab

Este repositório fornece um ambiente `Spark 3.5.7` com suporte a `Delta Lake 3.3.2` para experimentação.

----

## Objetivo

O objetivo deste repositório é fornecer os arquivos para o desenvolvedor executar experimentos em um cluster `Spark 3.5.7`, em modo client, simulado a partir do Docker, com suporte ao Delta Lake 3.3.2. Com isso, o desenvolvedor pode experimentar diversas configurações para a sessão de sua aplicação (`SparkSession`) sem se preocupar com custos de uso de cloud, limitado apenas às condições do seu equipamento.

----

## O que não esperar?

O objetivo deste repositório **não** é apresentar um projeto de produto de dados. Portanto, não trataremos de integrações, transformações ou enriquecimento de dados a fim de suprir uma necessidade de negócio específica.

----

## Software necessários

- [Docker Engine](https://docs.docker.com/engine/install/)
- [Docker Compose](https://docs.docker.com/compose/)
- [Task](https://taskfile.dev/) - Executor de tarefas (alternativa ao Make)

É recomendado o uso de sistemas operacionais GNU/Linux, porém nada impede do usuário realizar as adaptações deste projeto para o seu sistema operacional de preferência.

----

## Simulações

Cada pasta em [experiments](experiments) é uma simulação completa de um problema de pipeline. Ela contém o código que gera os dados, o código com o problema e as soluções. Você executa o problema, encontra a causa na Spark UI e depois compara com as soluções.

```sh
task up                    # inicia o cluster (cria a imagem na primeira vez)
task list                  # lista os experimentos
task run EXP=spill-sort    # executa o problema, gerando os dados se necessário
```

Cada execução mostra os links da Spark UI. Comece pelo `README.md` do experimento. O `SOLUTION.md` tem as respostas, então deixe-o para o final. Os textos dos experimentos estão em inglês.

| Comando | O que faz |
|---|---|
| `task run EXP=<nome> STEP=<arquivo sem .py>` | Executa outra etapa, como uma solução |
| `task run EXP=<nome> HOLD=true` | Mantém a aplicação ativa até você pressionar Enter |
| `task up WORKERS=3` | Inicia o cluster com mais workers |
| `task clean EXP=<nome>` | Apaga os dados de um experimento |
| `task down` | Para o cluster e mantém os dados e os logs |

O cluster padrão tem 2 workers com 4 cores e 4 GB cada. O Docker precisa de cerca de 8 CPUs e 14 GB de memória.

### Se você conhece o Databricks

| Databricks | Aqui |
|---|---|
| Página Compute | Spark Master UI, <http://localhost:9090> |
| Spark UI de um cluster ativo | O primeiro link mostrado pelo `task run` |
| Spark UI de um job finalizado | History Server, <http://localhost:18080> |
| Notebook | `problem.py` e as outras etapas, no formato de notebook do Databricks |
| Spark config do cluster | `compute.conf`, ou `<etapa>.conf` para uma única etapa |

Para adicionar um experimento, copie [experiments/_template](experiments/_template).

Os primeiros experimentos deste projeto usavam um dataset de 24 GB e outro cluster. Eles estão na tag [`spark-apps-archive`](https://github.com/lkellermann/spark-lab/tree/spark-apps-archive/spark-apps).

----

## Como monitorar a execução da minha aplicação?

Para monitorar a execução da sua aplicação, basta acessar o `Spark Master UI` pelo seu navegador preferido a partir do endereço`localhost:9090`.

![Spark Master UI](images/spark-master.png "Spark Master UI")

----

## Como avaliar as aplicações já executadas?

Para avaliar aplicações cuja execução já fora finalizada, basta acessar o  `Spark History Server UI` pelo seu navegador preferido a partir do endereço `localhost:18080`.

![Spark History Server UI](images/spark-history.png "Spark History Server UI")

----

## Referências

- [Setting up a Spark standalone cluster on Docker in layman terms](https://medium.com/@MarinAgli1/setting-up-a-spark-standalone-cluster-on-docker-in-layman-terms-8cbdc9fdd14b)
