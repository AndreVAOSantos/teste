const express = require('express');
const http = require('http');
const { Server } = require("socket.io");
const { Kafka } = require('kafkajs');
const path = require('path');

// --- Configuração do Básico ---
const app = express();
const server = http.createServer(app);
const io = new Server(server);
const port = 3002;
let kafkaStatus = 'DISCONNECTED';
let processedEventCount = 0;
const lastEvents = [];
const stockLevels = {}; // Armazena o nível de estoque por produto_id
const CRITICAL_LIMIT = 10;

// --- Configuração do Kafka ---
const kafka = new Kafka({
  clientId: 'monitoring-service',
  brokers: [process.env.KAFKA_BROKERS || 'kafka:9092'],
  retry: {
    initialRetryTime: 300,
    retries: 10
  }
});

const consumer = kafka.consumer({ groupId: 'monitoring-group' });
const producer = kafka.producer();
const consumerTopic = 'stock-updates';
const producerTopic = 'stock-alerts';

// --- Servir o Painel ---
app.get('/panel', (req, res) => {
  res.sendFile(path.join(__dirname, 'public', 'index.html'));
});
app.use(express.static(path.join(__dirname, 'public')));

// --- Lógica do WebSocket ---
io.on('connection', (socket) => {
  console.log('Painel conectado');
  socket.emit('statusUpdate', { kafkaStatus, processedEventCount, stockLevels });
  socket.emit('initialEvents', lastEvents);
  socket.on('disconnect', () => {
    console.log('Painel desconectado');
  });
});

// --- Funções Auxiliares ---
const updatePanel = (event, type = 'consumed') => {
  processedEventCount++;
  const eventWithType = { ...event, panel_event_type: type };
  lastEvents.push(eventWithType);
  if (lastEvents.length > 50) {
    lastEvents.shift();
  }
  io.emit('newEvent', eventWithType);
  io.emit('statusUpdate', { kafkaStatus, processedEventCount, stockLevels });
};

const createAlert = (product) => {
  return {
    produto_id: product.produto_id,
    nome_produto: product.nome_produto,
    estoque_atual: stockLevels[product.produto_id].quantity,
    limite_critico: CRITICAL_LIMIT,
    severidade: "ALTA",
    mensagem: "Estoque crítico! Realizar reposição urgente.",
    timestamp: new Date().toISOString()
  };
};

// --- Lógica Principal ---
const run = async () => {
  try {
    console.log('Conectando ao Kafka...');
    await consumer.connect();
    await producer.connect();
    await consumer.subscribe({ topic: consumerTopic, fromBeginning: true });

    kafkaStatus = 'CONNECTED';
    io.emit('statusUpdate', { kafkaStatus, processedEventCount, stockLevels });
    console.log('Conectado ao Kafka e inscrito no tópico.');

    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        const event = JSON.parse(message.value.toString());
        console.log(`Evento recebido de ${topic}:`, event);

        // Atualiza estado do estoque
        const { produto_id, nome_produto, quantidade } = event;
        if (!stockLevels[produto_id]) {
          stockLevels[produto_id] = { quantity: 0, name: nome_produto };
        }
        stockLevels[produto_id].quantity += quantidade;
        event.estoque_atual = stockLevels[produto_id].quantity; // Adiciona para o painel

        updatePanel(event, 'consumed');

        // Verifica a regra de negócio
        if (stockLevels[produto_id].quantity < CRITICAL_LIMIT) {
          console.log(`Estoque crítico detectado para ${produto_id}. Gerando alerta...`);
          const alertEvent = createAlert(event);

          await producer.send({
            topic: producerTopic,
            messages: [{ value: JSON.stringify(alertEvent) }],
          });

          console.log('Alerta publicado:', alertEvent);
          updatePanel(alertEvent, 'published');
        }
      },
    });

  } catch (error) {
    console.error('Falha na operação com Kafka:', error);
    kafkaStatus = 'ERROR';
    io.emit('statusUpdate', { kafkaStatus, processedEventCount, stockLevels });
    setTimeout(run, 10000); // Tenta reconectar
  }
};

// --- Iniciar o servidor e a lógica principal ---
server.listen(port, () => {
  console.log(`Monitoring Service rodando na porta ${port}`);
  console.log(`Painel disponível em http://localhost:${port}/panel`);
  run();
});

// --- Tratamento de Encerramento ---
const gracefulShutdown = async () => {
  console.log('Desconectando do Kafka...');
  await consumer.disconnect();
  await producer.disconnect();
  server.close(() => {
    console.log('Servidor encerrado.');
    process.exit(0);
  });
};

process.on('SIGTERM', gracefulShutdown);
process.on('SIGINT', gracefulShutdown);
