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
| `task up MONITORING=false` | Inicia o cluster sem o Grafana, veja [abaixo](#como-monitorar-cpu-memória-e-a-jvm) |
| `task clean EXP=<nome>` | Apaga os dados de um experimento |
| `task down` | Para o cluster e mantém os dados, os logs e as métricas |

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

## Como monitorar CPU, memória e a JVM?

O `task up` também inicia o Grafana, em <http://localhost:3000>. O dashboard Spark Lab mostra a CPU, a memória, as escritas em disco e a rede de cada container, o heap e os garbage collections do driver e dos executors, e os logs deles. Também mostra as tasks em andamento, concluídas com sucesso e com falha de cada execução, o tempo e o tamanho de cada task, o spill e o shuffle, e o espaço livre em disco. Clique em uma execução na tabela para ver só o período dela. Para ver só alguns containers, escolha-os em `Container`, no topo. Os gráficos e os logs do driver e dos executors acompanham a escolha. A tabela de execuções e as tasks finalizadas não mudam. Cada container tem a mesma cor em todos os gráficos, e um executor tem a cor do worker dele.

- Uma execução pode terminar com sucesso mesmo com tasks com falha, porque o Spark tenta cada task até 4 vezes. As tasks que o próprio Spark interrompe, por exemplo porque o stage delas falhou, não contam como sucesso nem como falha.
- Para encontrar dados desbalanceados (skew), procure pontos muito acima dos outros em `Task time` e `Task size`, ou um stage com o máximo muito acima do percentil 75 na tabela ao lado das execuções. O tamanho de uma task é o que ela leu, de arquivos ou do cache e do shuffle.
- O spill e o shuffle vêm do Spark, com os mesmos valores da Spark UI. O Spark só conta uma task quando ela termina, então eles sobem em degraus.
- Para ver os arquivos de spill e shuffle crescerem enquanto as tasks rodam, olhe o espaço livre em disco. Todos os containers usam o mesmo disco, então há uma linha só para todos.
- Use as escritas em disco para ver quando o disco está ocupado, não para medir o spill. O Linux grava os arquivos algum tempo depois do Spark, e nunca grava os que são apagados antes disso.
- As métricas são mantidas por um ano, ou até ocuparem 2 GB. Os logs não têm limite. Ambos continuam lá depois do `task down`. Para apagá-los, execute `docker volume rm spark-lab_monitoring-data` com o cluster parado.
- O monitoramento acrescenta cerca de 2 segundos a cada execução e usa cerca de 600 MB de memória. Só compare os tempos de execuções em que ele estava ligado nas duas, ou desligado nas duas.
- O primeiro `task up` baixa a imagem dele, que tem cerca de 1 GB.
- O container de monitoramento pode controlar o Docker pelo socket, que ele usa para ler as métricas dos containers.

Para usar o cluster sem ele, execute `task up MONITORING=false`. O histórico é mantido, mas não terá as execuções feitas nesse período.

----

## Onde estão os logs do driver e dos executors?

Em `executor-logs/<aplicação>`, com ou sem o monitoramento. A pasta `driver` tem os logs do driver, e as pastas `0`, `1` e assim por diante têm os de cada executor:

| Arquivo | O que tem |
| --- | --- |
| `stdout` | No driver, tudo o que o código Python imprime, inclusive os erros dele |
| `stderr` | Os logs do Spark, escritos pelo Log4j. Nos executors, também o que o código Python imprime dentro de uma task |
| `gc.log` | O log de garbage collection da JVM |

Os logs do driver ficam em `executor-logs/running` até a execução terminar. Se o driver falhar antes de ter uma aplicação, eles vão para `executor-logs/not-started-<execução>`. Nada apaga os logs, nem o `task down`.

Com o monitoramento ligado, o `stdout`, o `stderr` e o `log4j` também têm um painel cada no fim do dashboard. Lá, o `stderr` não repete as linhas do Log4j. Use os filtros no topo para escolher o driver ou um executor, o nível do Log4j, ou um texto. O botão de download à direita de cada painel salva as linhas que passam pelos filtros em texto, JSON ou CSV, até as últimas 5000. Para os logs completos, use os arquivos acima.

----

## Referências

- [Setting up a Spark standalone cluster on Docker in layman terms](https://medium.com/@MarinAgli1/setting-up-a-spark-standalone-cluster-on-docker-in-layman-terms-8cbdc9fdd14b)
