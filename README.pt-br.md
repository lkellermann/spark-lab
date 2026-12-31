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

- [Git](https://git-scm.com/downloads)
- [Docker Engine](https://docs.docker.com/engine/install/) e [Docker Compose](https://docs.docker.com/compose/), com cerca de 8 CPUs e 14 GB de memória para o Docker. No Mac, use o [Docker Desktop](https://docs.docker.com/desktop/setup/install/mac-install/) ou o [Colima](https://github.com/abiosoft/colima), e configure neles as CPUs e a memória
- Cerca de 15 GB livres em disco: 5 GB para as imagens e até 7 GB para os dados de todos os experimentos
- [Task](https://taskfile.dev/), um executor de tarefas (alternativa ao Make)
- De preferência, um sistema GNU/Linux ou outro do tipo Unix. Em outros sistemas, podem ser necessárias adaptações

```sh
git clone https://github.com/lkellermann/spark-lab.git
cd spark-lab
task up                    # inicia o cluster
task list                  # lista os experimentos
task run EXP=spill-sort    # executa o problema, gerando os dados se necessário
task down                  # para o cluster
```

O primeiro `task up` demora mais, porque baixa a imagem do Spark, de cerca de 530 MB, e a do [Grafana](#monitore-com-o-grafana), de cerca de 1 GB. Se não houver uma imagem publicada para os arquivos de `docker/`, ele cria uma e baixa cerca de 1,8 GB.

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
| `task up MONITORING=false` | Inicia o cluster sem o [Grafana](#monitore-com-o-grafana) |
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
- **Monitoramento:** cada sessão é uma execução no Grafana, com o nome `spark-sql/<data>-<hora>`. Isso não funciona se você iniciar o `spark-sql` por conta própria dentro do container.

## Onde olhar

| Para ver | Abra |
|---|---|
| A Spark UI de uma aplicação em execução | O primeiro link mostrado pelo `task run` |
| A Spark UI de uma aplicação finalizada | History Server, <http://localhost:18080> |
| Os workers e as aplicações do cluster | Spark Master UI, <http://localhost:9090> |
| CPU, memória, a JVM e as tasks ao longo do tempo | [Grafana](#monitore-com-o-grafana), <http://localhost:3000> |
| Os logs completos do driver e dos executors | A pasta [`executor-logs`](#leia-os-logs) |

O primeiro link só funciona enquanto a aplicação está em execução. Se ela terminar antes de você abri-lo, use `HOLD=true` ou o History Server, que mostra uma execução alguns segundos depois do fim dela.

### Se você conhece o Databricks

| Databricks | Aqui |
|---|---|
| Página Compute | Spark Master UI |
| Spark UI de um cluster ativo | O primeiro link mostrado pelo `task run` |
| Spark UI de um job finalizado | History Server |
| Notebook | `problem.py` e as outras etapas, no formato de notebook do Databricks |
| Spark config do cluster | `compute.conf`, ou `<etapa>.conf` para uma única etapa |

## Monitore com o Grafana

O `task up` também inicia o Grafana, em <http://localhost:3000>. O dashboard Spark Lab mostra:

- **Containers:** a CPU, a memória, as escritas em disco e a rede de cada um, e o espaço livre em disco.
- **JVM:** o heap e os garbage collections do driver e dos executors.
- **Tasks:** as tasks em andamento, concluídas com sucesso e com falha de cada execução, o tempo e o tamanho de cada task, e o spill e o shuffle.
- **Logs:** um painel para cada um de `stdout`, `stderr` e `log4j`, no fim.

Clique em uma execução na tabela para ver só o período dela, ou no `App ID` dela para abri-la no History Server. Para ver só alguns containers, escolha-os em `Container`, no topo. Os gráficos e os logs do driver e dos executors acompanham a escolha, mas a tabela de execuções e as tasks finalizadas não mudam. Cada container tem a mesma cor em todos os gráficos, e um executor tem a cor do worker dele.

### Leia os gráficos

- **Dados desbalanceados (skew):** procure pontos muito acima dos outros em `Task time` e `Task size`, ou um stage com o máximo muito acima do percentil 75 na tabela ao lado das execuções. O tamanho de uma task é o que ela leu, de arquivos ou do cache e do shuffle.
- **Spill e shuffle:** vêm do Spark, com os mesmos valores da Spark UI. O Spark só conta uma task quando ela termina, então eles sobem em degraus. Para ver os arquivos crescerem enquanto as tasks rodam, olhe o espaço livre em disco. Todos os containers usam o mesmo disco, então há uma linha só para todos.
- **Escritas em disco:** use-as para ver quando o disco está ocupado, não para medir o spill. O Linux grava os arquivos algum tempo depois do Spark, e nunca grava os que são apagados antes disso.
- **Tasks com falha:** uma execução pode terminar com sucesso mesmo com algumas, porque o Spark tenta cada task até 4 vezes. As tasks que o próprio Spark interrompe, por exemplo porque o stage delas falhou, não contam como sucesso nem como falha.

### Quanto custa

- **Tempo e memória:** o monitoramento acrescenta cerca de 2 segundos a cada execução e usa cerca de 600 MB de memória. Só compare os tempos de execuções em que ele estava ligado nas duas, ou desligado nas duas.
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

## Adicione um experimento

Copie [experiments/_template](experiments/_template) e adicione o experimento à tabela [acima](#resolva-um-experimento). O `task list` o encontra sozinho.

Se você mudar o [Dockerfile](docker/Dockerfile) ou um arquivo que ele copia, o próximo `task up` cria a imagem de novo.

## Verifique as suas mudanças

Você também precisa do [uv](https://docs.astral.sh/uv/getting-started/installation/), que executa os linters.

| Comando | O que faz |
|---|---|
| `task setup` | Instala um git hook que verifica os arquivos de cada commit |
| `task lint` | Verifica todos os arquivos e corrige o que consegue |
| `task scan` | Procura vulnerabilidades conhecidas na imagem, e a cria se os arquivos dela mudaram |
| `task test EXP=<nome>` | Executa todas as etapas de um experimento, para verificar que nenhuma falha |
| `task release:test` | Testa os scripts que calculam as [versões](#publique-uma-versão) e listam as dependências |
| `task deps` | Lista do que o lab [depende](#atualize-as-dependências), e o que o Dependabot não atualiza |

As verificações cobrem Python, Markdown, scripts shell, o Dockerfile, o Docker Compose e o GitHub Actions. Cada pull request também passa por elas, além de executar os experimentos que ele muda. Se ele mudar o cluster, que é o `docker/`, o `taskfile.dist.yml` ou a própria CI, executa todos. Toda segunda-feira, a CI executa tudo na `main`.

O scan procura vulnerabilidades conhecidas e falha se houver uma crítica que já tem correção. Atualize o pacote ou, se a vulnerabilidade não afetar o lab, aceite-a no [.grype.yaml](.grype.yaml), com o motivo. O [SECURITY.md](SECURITY.md), em inglês, explica as regras.

O pull request e o git hook fazem o scan se você mudar o `.grype.yaml` ou aquilo de que a imagem é feita: o Dockerfile, o `pom.xml` ou o `requirements.txt`. O git hook precisa do Docker e do [Grype](https://github.com/anchore/grype#installation), cujo banco de dados ocupa cerca de 4 GB. Para fazer um commit sem ele, use `SKIP=grype git commit`.

## Contribua

- **Para relatar um problema ou sugerir uma ideia,** abra uma [issue](https://github.com/lkellermann/spark-lab/issues).
- **Para relatar uma vulnerabilidade,** siga o [SECURITY.md](SECURITY.md), em inglês. Não abra uma issue pública para isso.
- **Para propor uma mudança,** faça um fork do repositório e abra um pull request para a `main`. Veja como [adicionar um experimento](#adicione-um-experimento) e como [verificar as suas mudanças](#verifique-as-suas-mudanças).

O pull request precisa da verificação `passed` verde, que inclui os linters, e os experimentos e o scan da imagem se a sua mudança os afetar. Ele também precisa estar atualizado com a `main`.

Use [commits convencionais](https://www.conventionalcommits.org/pt-br/v1.0.0/). A primeira linha, como `docs: add the Apache-2.0 license.`, termina com ponto final e tem até 100 caracteres.

## Atualize as dependências

Toda semana, o [Dependabot](.github/dependabot.yml) abre pull requests com as novas versões, e a CI executa todos os experimentos com as que o cluster usa. Ele só lê alguns arquivos, então um link no Dockerfile ficaria de fora. Adicione um jar ao [pom.xml](docker/pom.xml), e um pacote Python ao [requirements.txt](docker/requirements.txt).

O `task deps` lista primeiro as que você precisa atualizar à mão, com a última versão do Spark, do Task e do uv. Para outra versão do Spark, mude estas partes juntas:

- **No [Dockerfile](docker/Dockerfile):** o `SPARK_VERSION`, o checksum do download e a versão do Py4J no `PYTHONPATH`.
- **No [pom.xml](docker/pom.xml):** o nome do jar `delta-spark`, que tem a versão do Spark para a qual ele foi feito. Se ainda não houver um jar para ela, espere o próximo Delta Lake.

## Publique uma versão

O lab tem as suas próprias versões, como `v1.1.0`. As tags do git são a única fonte delas, então não há nenhum arquivo para mudar. Cada versão começa como uma candidata, para testar antes do lançamento. Você precisa do uv e do [GitHub CLI](https://cli.github.com/).

```sh
task release:rc               # publica uma candidata, como v1.1.0-rc.1
task up VERSION=1.1.0-rc.1    # testa a candidata
task release:promote          # lança a última candidata, como v1.1.0
```

- **`task release:rc`** cria a tag no seu commit atual, que precisa estar na `main` no GitHub. O GitHub então cria e testa a imagem para Intel/AMD e ARM, publica a imagem e cria uma pre-release. Sem `VERSION`, o `task up` nunca baixa uma candidata.
- **`task release:promote`** lança a mesma imagem, sem criá-la de novo. A partir daí, o `task up` a baixa. Para lançar outra candidata, use `RC_TAG=v1.1.0-rc.1`.

Cada release tem dois arquivos, `sbom-amd64.spdx.json` e `sbom-arm64.spdx.json`, que listam os pacotes da imagem. Depois de publicar uma release, inclusive a de uma candidata, ninguém pode mudar os arquivos nem mover a tag dela. Se você a apagar, o número dela não pode ser usado de novo.

O número depende do que mudou desde o último lançamento:

| Mudança | Próxima versão |
|---|---|
| Um commit com `!`, como `feat!: ...` | Major, `v2.0.0` |
| Um commit `feat`, ou outra versão do Spark ou do Delta Lake | Minor, `v1.1.0` |
| Qualquer outra coisa | Patch, `v1.0.1` |

- **Para aumentá-lo,** use `BUMP`, como `task release:rc BUMP=major`. Ele nunca diminui o número, e as próximas candidatas o mantêm.
- **Se um arquivo de `.github/workflows` mudar na `main` depois de uma candidata,** o GitHub não deixa lançá-la. Crie outra candidata.
- **Se o scan da imagem falhar em uma segunda-feira,** falta uma correção de segurança na imagem publicada. Publique outra versão, mesmo que nada mais tenha mudado.

## Sobre o projeto

- Os primeiros experimentos usavam um dataset de 24 GB e outro cluster. Eles estão na tag [`spark-apps-archive`](https://github.com/lkellermann/spark-lab/tree/spark-apps-archive/spark-apps).
- Referência: [Setting up a Spark standalone cluster on Docker in layman terms](https://medium.com/@MarinAgli1/setting-up-a-spark-standalone-cluster-on-docker-in-layman-terms-8cbdc9fdd14b)

## Licença

[Apache License 2.0](LICENSE), em inglês. A imagem também tem o Spark, o Delta Lake e outros softwares, cada um com a sua própria licença.
