# Monitoramento e logs

*[Read in English](monitoring.md)*

Como ler os gráficos do Grafana, e onde encontrar os logs de cada execução.

## Monitore com o Grafana

O `task up` também inicia o Grafana, em <http://localhost:3000>. No [tamanho](../README.pt-br.md#escolha-um-tamanho) `xsmall` ele fica desligado, porque ocupa memória de que o cluster pode precisar. Para usá-lo nele, execute `task up SIZE=xsmall MONITORING=true`. O dashboard Spark Lab mostra:

- **Containers:** a CPU, a memória, as escritas em disco e a rede de cada um, e o espaço livre em disco.
- **JVM:** o heap e os garbage collections do driver e dos executors.
- **Tasks:** as tasks em andamento, concluídas com sucesso e com falha de cada execução, o tempo e o tamanho de cada task, e o spill e o shuffle.
- **Logs:** um painel para cada um de `stdout`, `stderr` e `log4j`, no fim.

Clique em uma execução na tabela para ver só o período dela, ou no `App ID` dela para abri-la no History Server. Você também pode escolher uma ou mais aplicações em `App ID`, no topo, e pesquisar pelo ID ou pelo nome do experimento. Para ver só alguns containers, escolha-os em `Container`, no topo. Os gráficos e os logs do driver e dos executors acompanham a escolha, mas a tabela de execuções e as tasks finalizadas não mudam. Cada container tem a mesma cor em todos os gráficos, e um executor tem a cor do worker dele.

A tabela mostra as 350 execuções mais recentes do período, e os gráficos do driver e dos executors acompanham a tabela. Para ver mais, escolha 1000 ou todas em `Show`, no topo. O `App ID` sempre lista todas as execuções, então você também pode escolher nele uma mais antiga.

Cada sessão do `task sql` também é uma execução, com o nome `spark-sql/<data>-<hora>`. Isso não funciona se você iniciar o `spark-sql` por conta própria dentro do container.

### Leia os gráficos

- **Dados desbalanceados (skew):** procure pontos muito acima dos outros em `Task time` e `Task size`, ou um stage com o máximo muito acima do percentil 75 na tabela ao lado das execuções. O tamanho de uma task é o que ela leu, de arquivos ou do cache e do shuffle.
- **Spill e shuffle:** vêm do Spark, com os mesmos valores da Spark UI. O Spark só conta uma task quando ela termina, então eles sobem em degraus. Para ver os arquivos crescerem enquanto as tasks rodam, olhe o espaço livre em disco. Todos os containers usam o mesmo disco, então há uma linha só para todos.
- **Escritas em disco:** use-as para ver quando o disco está ocupado, não para medir o spill. O Linux grava os arquivos algum tempo depois do Spark, e nunca grava os que são apagados antes disso.
- **Tasks com falha:** uma execução pode terminar com sucesso mesmo com algumas, porque o Spark tenta cada task até 4 vezes. As tasks que o próprio Spark interrompe, por exemplo porque o stage delas falhou, não contam como sucesso nem como falha.

### Quanto custa

- **Tempo e memória:** o monitoramento acrescenta cerca de 2 segundos a cada execução e usa cerca de 400 MB de memória. Só compare os tempos de execuções em que ele estava ligado nas duas, ou desligado nas duas.
- **Períodos longos são lentos:** ele só pode usar 1 CPU, para deixar as outras para o Spark. A última hora carrega em cerca de 1 segundo, mas 7 dias com centenas de execuções levam 2 minutos ou mais, e os gráficos do heap e dos garbage collections podem não carregar. Para acelerar, escolha uma execução em `App ID`: com uma só, 7 dias levam cerca de 10 segundos. Os gráficos também são atualizados com menos frequência quando o período é maior.
- **Disco:** a imagem dele tem cerca de 1 GB para baixar. As métricas são mantidas por um ano, ou até ocuparem 2 GB. Os logs não têm limite. Ambos continuam lá depois do `task down`. Para apagá-los, execute `docker volume rm spark-lab_monitoring-data` com o cluster parado.
- **Acesso:** o container de monitoramento pode controlar o Docker pelo socket, que ele usa para ler as métricas dos containers.

Para usar o cluster sem ele, execute `task up MONITORING=false`. O histórico é mantido, mas não terá as execuções feitas nesse período.

## Leia os logs

Cada execução grava os logs em `executor-logs/<aplicação>`, com ou sem o monitoramento. A pasta `driver` tem os logs do driver, e as pastas `0`, `1` e assim por diante têm os de cada executor:

| Arquivo | O que tem |
|---|---|
| `stdout` | No driver, tudo o que o código Python imprime, inclusive os erros dele |
| `stderr` | Os logs do Spark, escritos pelo Log4j. Nos executors, também o que o código Python imprime dentro de uma task |
| `gc.log` | O log de garbage collection da JVM |

- **No terminal:** o `task run` não mostra as linhas `INFO` nem alguns avisos que toda execução tem. Os arquivos têm tudo.
- **Durante a execução:** os logs do driver ficam em `executor-logs/running` até ela terminar.
- **Se o driver falhar** antes de ter uma aplicação, eles vão para `executor-logs/not-started-<execução>`.
- **Com o `task sql`:** não há a pasta `driver`, porque o driver só escreve no seu terminal. No Grafana, os painéis `stdout` e `stderr` ficam vazios, mas o `log4j` tem as tasks que falharam. Se o Spark rejeitar uma consulta antes de executá-la, por exemplo por causa do nome errado de uma coluna, o erro só aparece no seu terminal.
- **Limpeza:** nada apaga os logs, nem o `task down`.

No Grafana, use os filtros no topo para escolher o driver ou um executor, o nível do Log4j, ou um texto. O painel `stderr` não repete as linhas do Log4j. O botão de download à direita de cada painel salva as linhas que passam pelos filtros em texto, JSON ou CSV, até as últimas 5000. Para os logs completos, use os arquivos acima.
