# Sistema de Monitoramento e Alerta de Estoque

Este projeto implementa um sistema de monitoramento e alerta de estoque utilizando uma arquitetura de microsserviços com coreografia baseada em eventos. A comunicação entre os serviços é realizada exclusivamente através do Apache Kafka.

## Arquitetura

O sistema é composto por três microsserviços, cada um executando em seu próprio container Docker e conectado a redes isoladas:

1.  **Data Ingestion Service**: Simula a entrada de dados de estoque (vendas e reposições) e publica eventos no tópico `stock-updates` do Kafka.
2.  **Monitoring Service**: Consome eventos do tópico `stock-updates`, mantém o estado do estoque de cada produto, e publica alertas no tópico `stock-alerts` quando o estoque atinge um nível crítico (inferior a 10 unidades).
3.  **Notification Service**: Consome eventos do tópico `stock-alerts` e simula o envio de notificações, registrando os alertas em log.

## Tecnologias Utilizadas

*   **Linguagem**: Node.js
*   **Framework Web**: Express.js (para os painéis)
*   **Broker de Mensagens**: Apache Kafka
*   **Cliente Kafka**: `kafkajs`
*   **Containerização**: Docker e Docker Compose

## Como Executar o Sistema

### Pré-requisitos

*   Docker
*   Docker Compose

### Passos para Iniciar

1.  **Clone o repositório**:
    ```bash
    git clone <url-do-repositorio>
    cd <diretorio-do-projeto>
    ```

2.  **Construa e inicie os containers**:
    Execute o seguinte comando na raiz do projeto. Ele irá construir as imagens Docker para cada serviço e iniciar todos os containers na ordem correta.
    ```bash
    docker-compose up --build
    ```
    O sistema pode levar alguns instantes para iniciar completamente, pois os serviços aguardam o Kafka estar saudável.

## Como Acessar os Painéis

Cada serviço possui um painel web para visualização de eventos em tempo real.

*   **Data Ingestion Service Panel**: [http://localhost:3001/panel](http://localhost:3001/panel)
    *   Mostra os eventos de atualização de estoque que estão sendo publicados.

*   **Monitoring Service Panel**: [http://localhost:3002/panel](http://localhost:3002/panel)
    *   Mostra os eventos de estoque consumidos, os alertas publicados e o nível de estoque atual de cada produto.

*   **Notification Service Panel**: [http://localhost:3003/panel](http://localhost:3003/panel)
    *   Mostra o histórico de alertas críticos recebidos.

## Verificando o Fluxo Completo

1.  Abra os três painéis em seu navegador.
2.  O painel do **Data Ingestion Service** começará a exibir eventos de "venda" e "reposição" a cada 7 segundos.
3.  O painel do **Monitoring Service** mostrará esses mesmos eventos sendo consumidos e a tabela de "Níveis de Estoque Atuais" será atualizada.
4.  Quando o estoque de um produto ficar abaixo de 10, o **Monitoring Service** publicará um alerta. Este alerta aparecerá em seu fluxo de eventos.
5.  Imediatamente, o painel do **Notification Service** exibirá o alerta recebido.

## Verificando os Logs

Para inspecionar os logs de um serviço específico, abra um novo terminal e use o comando:

```bash
docker-compose logs -f <nome-do-servico>
```

**Exemplos**:
```bash
docker-compose logs -f data-ingestion-service
docker-compose logs -f monitoring-service
docker-compose logs -f notification-service
```

## Como Parar o Sistema

Para parar todos os containers e remover as redes criadas, pressione `Ctrl + C` no terminal onde o `docker-compose up` está rodando, e depois execute:

```bash
docker-compose down
```
