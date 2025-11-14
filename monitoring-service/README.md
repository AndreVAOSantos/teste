# Monitoring Service

Este serviço consome eventos de atualização de estoque do tópico `stock-updates`, monitora os níveis de estoque e publica alertas no tópico `stock-alerts` quando o estoque de um produto atinge um nível crítico.

- **Porta**: 3002
- **Painel**: http://localhost:3002/panel
- **Consome de**: `stock-updates`
- **Publica em**: `stock-alerts`
