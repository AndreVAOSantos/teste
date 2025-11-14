const socket = io();

const kafkaStatusEl = document.getElementById('kafka-status');
const eventCountEl = document.getElementById('event-count');
const eventsBodyEl = document.getElementById('events-body');
const stockBodyEl = document.getElementById('stock-body');

// --- Funções de Atualização da UI ---
const updateStatusUI = ({ kafkaStatus, processedEventCount }) => {
    kafkaStatusEl.textContent = kafkaStatus;
    kafkaStatusEl.className = 'status';
    if (kafkaStatus === 'CONNECTED') {
        kafkaStatusEl.classList.add('connected');
    } else if (kafkaStatus === 'DISCONNECTED') {
        kafkaStatusEl.classList.add('disconnected');
    } else {
        kafkaStatusEl.classList.add('error');
    }
    eventCountEl.textContent = processedEventCount;
};

const updateStockTableUI = (stockLevels) => {
    stockBodyEl.innerHTML = ''; // Limpa a tabela
    for (const productId in stockLevels) {
        const stock = stockLevels[productId];
        const row = document.createElement('tr');
        row.innerHTML = `
            <td>${productId}</td>
            <td>${stock.name}</td>
            <td>${stock.quantity}</td>
        `;
        if (stock.quantity < 10) { // Limite crítico
            row.style.backgroundColor = '#f8d7da';
            row.style.color = '#721c24';
        }
        stockBodyEl.appendChild(row);
    }
};

const addEventToTableUI = (event) => {
    const row = document.createElement('tr');
    const timestamp = new Date(event.timestamp).toLocaleString();

    let details = '';
    let eventTypeClass = '';

    if (event.panel_event_type === 'consumed') {
        eventTypeClass = 'event-consumed';
        details = `[Consumido] Operação: ${event.tipo_operacao}, Produto: ${event.produto_id}, Qtd: ${event.quantidade}, Estoque Resultante: ${event.estoque_atual}`;
    } else if (event.panel_event_type === 'published') {
        eventTypeClass = 'event-published';
        details = `[ALERTA] Produto: ${event.produto_id}, Estoque Atual: ${event.estoque_atual}, Mensagem: ${event.mensagem}`;
    }

    row.innerHTML = `
        <td>${timestamp}</td>
        <td class="${eventTypeClass}">${event.panel_event_type.toUpperCase()}</td>
        <td>${details}</td>
    `;

    eventsBodyEl.prepend(row);
    if (eventsBodyEl.children.length > 50) {
        eventsBodyEl.removeChild(eventsBodyEl.lastChild);
    }
};

// --- Listeners do Socket.IO ---
socket.on('connect', () => console.log('Conectado ao WebSocket'));
socket.on('disconnect', () => {
    kafkaStatusEl.textContent = 'DISCONNECTED';
    kafkaStatusEl.className = 'status disconnected';
});

socket.on('statusUpdate', (status) => {
    updateStatusUI(status);
    updateStockTableUI(status.stockLevels);
});

socket.on('initialEvents', (events) => {
    eventsBodyEl.innerHTML = '';
    events.forEach(addEventToTableUI);
});

socket.on('newEvent', (event) => {
    addEventToTableUI(event);
    eventCountEl.textContent = parseInt(eventCountEl.textContent, 10) + 1;
});
