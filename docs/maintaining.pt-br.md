# Manutenção do Spark Lab

*[Read in English](maintaining.md)*

Como atualizar as dependências do lab, e como publicar uma versão. Para propor uma mudança, veja o [CONTRIBUTING.pt-br.md](../CONTRIBUTING.pt-br.md).

## Atualize as dependências

Toda semana, o [Dependabot](../.github/dependabot.yml) abre pull requests com as novas versões, e a CI executa todos os experimentos com as que o cluster usa. Ele só lê alguns arquivos, então um link no Dockerfile ficaria de fora. Adicione um jar ao [pom.xml](../docker/pom.xml), e um pacote Python ao [requirements.txt](../docker/requirements.txt), com os hashes dele.

As imagens que só preparam arquivos no [Dockerfile](../docker/Dockerfile) têm um digest, como `python:3.13-slim@sha256:...`, para que ninguém possa mudar o conteúdo delas. Uma vez por mês, o Dependabot atualiza os digests, mas não as versões.

- **Para usar outra versão de uma delas,** mude a tag e o digest juntos, porque o Docker ignora a tag. Para ver o digest, use `docker buildx imagetools inspect python:3.13-slim`.
- **A imagem do Java não tem digest,** porque o Java dela vai para a nossa imagem. Assim, cada build recebe as últimas correções de segurança.

O `task deps` lista primeiro as que você precisa atualizar à mão, com a última versão do Spark, do Task e do uv. Para outra versão do Spark, mude estas partes juntas:

- **No [Dockerfile](../docker/Dockerfile):** o `SPARK_VERSION`, o checksum do download e a versão do Py4J no `PYTHONPATH`.
- **No [pom.xml](../docker/pom.xml):** o nome do jar `delta-spark`, que tem a versão do Spark para a qual ele foi feito. Se ainda não houver um jar para ela, espere o próximo Delta Lake.

## Publique uma versão

O lab tem as suas próprias versões, como `v1.1.0`. As tags do git são a única fonte delas, então não há nenhum arquivo para mudar. Cada versão começa como uma candidata, para testar antes do lançamento. Você precisa do uv e do [GitHub CLI](https://cli.github.com/).

1. Publique uma candidata, como `v1.1.0-rc.1`, com `task release:rc`.
2. Baixe a última candidata, com o comando do [README](../README.pt-br.md#outras-formas-de-baixar-o-lab), em uma pasta só dela. Nessa pasta, inicie-a com `task up VERSION=1.1.0-rc.1` e teste-a.
3. Lance a última candidata, como `v1.1.0`, com `task release:promote`.

- **`task release:rc`** cria a tag no seu commit atual, que precisa estar na `main` no GitHub. O GitHub então cria e testa a imagem para Intel/AMD e ARM, publica a imagem e cria uma pre-release. Sem `VERSION`, o `task up` nunca baixa uma candidata.
- **`task release:promote`** lança a mesma imagem, sem criá-la de novo. A partir daí, o `task up` a baixa. Para lançar outra candidata, use `RC_TAG=v1.1.0-rc.1`.

Cada release tem três arquivos: `spark-lab.tar.gz`, o código que o README baixa, e `sbom-amd64.spdx.json` e `sbom-arm64.spdx.json`, que listam os pacotes da imagem. Depois de publicar uma release, inclusive a de uma candidata, ninguém pode mudar os arquivos nem mover a tag dela. Se você a apagar, o número dela não pode ser usado de novo.

O número depende do que mudou desde o último lançamento:

| Mudança | Próxima versão |
|---|---|
| Um commit com `!`, como `feat!: ...` | Major, `v2.0.0` |
| Um commit `feat`, ou outra versão do Spark ou do Delta Lake | Minor, `v1.1.0` |
| Qualquer outra coisa | Patch, `v1.0.1` |

- **Para aumentá-lo,** use `BUMP`, como `task release:rc BUMP=major`. Ele nunca diminui o número, e as próximas candidatas o mantêm.
- **Se um arquivo de `.github/workflows` mudar na `main` depois de uma candidata,** o GitHub não deixa lançá-la. Crie outra candidata.
- **Se o scan da imagem falhar em uma segunda-feira,** falta uma correção de segurança na imagem publicada. Publique outra versão, mesmo que nada mais tenha mudado.
