const socket = io();

const kafkaStatusEl = document.getElementById('kafka-status');
const alertCountEl = document.getElementById('alert-count');
const alertsBodyEl = document.getElementById('alerts-body');

// --- Funções de Atualização da UI ---
const updateStatus = ({ kafkaStatus, processedEventCount }) => {
    kafkaStatusEl.textContent = kafkaStatus;
    kafkaStatusEl.className = 'status';
    if (kafkaStatus === 'CONNECTED') {
        kafkaStatusEl.classList.add('connected');
    } else if (kafkaStatus === 'DISCONNECTED') {
        kafkaStatusEl.classList.add('disconnected');
    } else {
        kafkaStatusEl.classList.add('error');
    }
    alertCountEl.textContent = processedEventCount;
};

const addAlertToTable = (alert) => {
    const row = document.createElement('tr');
    const timestamp = new Date(alert.timestamp).toLocaleString();

    row.innerHTML = `
        <td>${timestamp}</td>
        <td>${alert.nome_produto} (${alert.produto_id})</td>
        <td>${alert.estoque_atual} (Limite: ${alert.limite_critico})</td>
        <td>${alert.mensagem}</td>
        <td>${alert.severidade}</td>
    `;

    alertsBodyEl.prepend(row);
    if (alertsBodyEl.children.length > 50) {
        alertsBodyEl.removeChild(alertsBodyEl.lastChild);
    }
};

// --- Listeners do Socket.IO ---
socket.on('connect', () => console.log('Conectado ao WebSocket'));
socket.on('disconnect', () => {
    kafkaStatusEl.textContent = 'DISCONNECTED';
    kafkaStatusEl.className = 'status disconnected';
});

socket.on('statusUpdate', (status) => {
    updateStatus(status);
});

socket.on('initialAlerts', (alerts) => {
    alertsBodyEl.innerHTML = '';
    alerts.forEach(addAlertToTable);
});

socket.on('newAlert', (alert) => {
    addAlertToTable(alert);
    alertCountEl.textContent = parseInt(alertCountEl.textContent, 10) + 1;
});
