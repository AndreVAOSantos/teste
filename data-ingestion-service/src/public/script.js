const socket = io();

const kafkaStatusEl = document.getElementById('kafka-status');
const eventCountEl = document.getElementById('event-count');
const eventsBodyEl = document.getElementById('events-body');

// --- Funções de Atualização da UI ---
const updateStatus = ({ kafkaStatus, processedEventCount }) => {
    // Atualiza status do Kafka
    kafkaStatusEl.textContent = kafkaStatus;
    kafkaStatusEl.className = 'status'; // Limpa classes antigas
    if (kafkaStatus === 'CONNECTED') {
        kafkaStatusEl.classList.add('connected');
    } else if (kafkaStatus === 'DISCONNECTED') {
        kafkaStatusEl.classList.add('disconnected');
    } else {
        kafkaStatusEl.classList.add('error');
    }

    // Atualiza contador de eventos
    eventCountEl.textContent = processedEventCount;
};

const addEventToTable = (event) => {
    const row = document.createElement('tr');

    const timestamp = new Date(event.timestamp).toLocaleString();
    const typeClass = event.tipo_operacao === 'venda' ? 'sale' : 'restock';

    row.innerHTML = `
        <td>${timestamp}</td>
        <td class="${typeClass}">${event.tipo_operacao}</td>
        <td>${event.produto_id}</td>
        <td>${event.nome_produto}</td>
        <td>${event.quantidade}</td>
    `;

    // Adiciona a nova linha no topo da tabela
    eventsBodyEl.prepend(row);

    // Limita o número de linhas na tabela para 50
    if (eventsBodyEl.children.length > 50) {
        eventsBodyEl.removeChild(eventsBodyEl.lastChild);
    }
};


// --- Listeners do Socket.IO ---
socket.on('connect', () => {
    console.log('Conectado ao servidor de WebSocket');
});

socket.on('disconnect', () => {
    console.log('Desconectado do servidor de WebSocket');
    kafkaStatusEl.textContent = 'DISCONNECTED';
    kafkaStatusEl.className = 'status disconnected';
});

socket.on('statusUpdate', (status) => {
    updateStatus(status);
});

socket.on('initialEvents', (events) => {
    eventsBodyEl.innerHTML = ''; // Limpa a tabela
    events.forEach(addEventToTable);
});

socket.on('newEvent', (event) => {
    addEventToTable(event);
    eventCountEl.textContent = parseInt(eventCountEl.textContent, 10) + 1;
});
