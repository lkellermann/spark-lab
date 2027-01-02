# Como contribuir com o Spark Lab

*[Read in English](CONTRIBUTING.md)*

Toda ajuda é bem-vinda. Você não precisa escrever código: um relato claro de algo que não funcionou também ajuda.

- **Para relatar um problema ou sugerir uma ideia,** abra uma [issue](https://github.com/lkellermann/spark-lab/issues/new/choose). Há um formulário para um bug, uma funcionalidade e um experimento, e você também pode começar com uma em branco. Os formulários estão em inglês, mas você pode responder em português.
- **Para relatar uma vulnerabilidade,** siga o [SECURITY.md](SECURITY.md), em inglês. Não abra uma issue pública para isso.
- **Para corrigir ou melhorar algo,** veja [Proponha uma mudança](#proponha-uma-mudança).
- **Para compartilhar um problema do Spark com o qual outros possam aprender,** veja [Adicione um experimento](#adicione-um-experimento). Se você não quiser escrevê-lo, sugira-o em uma issue.

## Proponha uma mudança

Você precisa do que o [README](README.pt-br.md#como-começar) lista e do [uv](https://docs.astral.sh/uv/getting-started/installation/), que executa os linters. Se `docker/` mudou na `main` depois da última release, o primeiro `task up` cria a imagem e baixa cerca de 1,8 GB.

1. **Faça um fork** do repositório, clone o seu fork e crie uma branch a partir da `main`.
2. **Instale o git hook** com `task setup`. Ele verifica os arquivos de cada commit.
3. **Faça a mudança.** Se você mudar o [Dockerfile](docker/Dockerfile) ou um arquivo que ele copia, o próximo `task up` cria a imagem de novo.
4. **Verifique-a** com `task lint`. Se você mudou um experimento, execute também `task test EXP=<nome>`, com o cluster iniciado. Veja [todas as verificações](#verifique-as-suas-mudanças).
5. **Faça o commit** com uma [mensagem convencional](#escreva-a-mensagem-do-commit).
6. **Abra um pull request** para a `main`, e preencha o modelo dele, em inglês ou português. Apague as partes que não se aplicam.

O pull request precisa da verificação `passed` verde, que inclui os linters, e os experimentos e o scan da imagem se a sua mudança os afetar. Ele também precisa estar atualizado com a `main`.

Este guia, o README e as páginas em [docs](docs) estão em inglês e em português. Se você só puder escrever em um dos dois, diga isso no pull request.

## Adicione um experimento

Copie [experiments/_template](experiments/_template) para `experiments/<nome>`, com um nome em letras minúsculas, números e hifens. Depois, preencha os arquivos, em inglês:

| Arquivo | O que vai nele |
|---|---|
| `README.md` | O incidente, e perguntas que a Spark UI pode responder. Descreva só os sintomas, não a causa |
| `setup.py` | Gera os dados. Mantenha-os pequenos, e iguais em toda execução. O número de linhas vai em uma constante chamada `ROWS`, para o tamanho `medium` |
| `problem.py` | O job com o problema |
| `compute.conf` | As configurações do Spark de todas as etapas. Para uma única etapa, use `<etapa>.conf`. Um valor pode vir do tamanho do cluster, como `${WORKER_MAX_HEAP}` |
| `solution_1_<nome_curto>.py` | Uma correção. Adicione um arquivo para cada uma |
| `SOLUTION.md` | A causa, o custo de cada correção e a carga e os números esperados em cada tamanho |

O [spill-sort](experiments/spill-sort) é um exemplo completo. Quando o seu funcionar:

1. Em [docker/config](docker/config), adicione as linhas dele para os outros [tamanhos](README.pt-br.md#escolha-um-tamanho), como `SPILL_SORT_ROWS`. Mais ou menos o mesmo número por core é um bom começo.
2. Execute `task test EXP=<nome>`, que executa todas as etapas. Se puder, teste também outro tamanho, como `task up SIZE=small`.
3. Escreva a carga dele e os números que você mediu no `SOLUTION.md` dele, em inglês. Para um tamanho que você não executou, escreva `not measured`.
4. Adicione-o à tabela do [README.md](README.md#solve-an-experiment) e do [README.pt-br.md](README.pt-br.md#resolva-um-experimento). O `task list` o encontra sozinho.

## Verifique as suas mudanças

| Comando | O que faz |
|---|---|
| `task setup` | Instala um git hook que verifica os arquivos de cada commit |
| `task lint` | Verifica todos os arquivos e corrige o que consegue |
| `task scan` | Procura vulnerabilidades conhecidas na imagem, e a cria se os arquivos dela mudaram |
| `task test EXP=<nome>` | Executa todas as etapas de um experimento, para verificar que nenhuma falha |
| `task release:test` | Testa os scripts que calculam as [versões](docs/maintaining.pt-br.md#publique-uma-versão) e listam as dependências |
| `task deps` | Lista do que o lab [depende](docs/maintaining.pt-br.md#atualize-as-dependências), e o que o Dependabot não atualiza |

As verificações cobrem Python, Markdown, scripts shell, o Dockerfile, o Docker Compose e o GitHub Actions. Cada pull request também passa por elas, além de executar os experimentos que ele muda. Se ele mudar o cluster, que é o `docker/`, o `taskfile.dist.yml` ou a própria CI, executa todos. Toda segunda-feira, a CI executa tudo na `main`.

O scan procura vulnerabilidades conhecidas e falha se houver uma crítica que já tem correção. Atualize o pacote ou, se a vulnerabilidade não afetar o lab, aceite-a no [.grype.yaml](.grype.yaml), com o motivo. O [SECURITY.md](SECURITY.md), em inglês, explica as regras.

O pull request e o git hook fazem o scan se você mudar o `.grype.yaml` ou aquilo de que a imagem é feita: o Dockerfile, o `pom.xml` ou o `requirements.txt`. O git hook precisa do Docker e do [Grype](https://github.com/anchore/grype#installation), cujo banco de dados ocupa cerca de 4 GB. Para fazer um commit sem ele, use `SKIP=grype git commit`.

## Escreva a mensagem do commit

Use [commits convencionais](https://www.conventionalcommits.org/pt-br/v1.0.0/), em inglês. A primeira linha, como `docs: add the Apache-2.0 license.`, termina com ponto final e tem até 100 caracteres.

O tipo importa, porque ele decide o número da [próxima versão](docs/maintaining.pt-br.md#publique-uma-versão).
