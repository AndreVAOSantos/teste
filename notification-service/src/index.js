const express = require('express');
const http = require('http');
const { Server } = require("socket.io");
const { Kafka } = require('kafkajs');
const path = require('path');

// --- Configuração do Básico ---
const app = express();
const server = http.createServer(app);
const io = new Server(server);
const port = 3003;
let kafkaStatus = 'DISCONNECTED';
let processedEventCount = 0;
const lastAlerts = []; // Armazena os últimos alertas recebidos

// --- Configuração do Kafka ---
const kafka = new Kafka({
  clientId: 'notification-service',
  brokers: [process.env.KAFKA_BROKERS || 'kafka:9092'],
  retry: {
    initialRetryTime: 300,
    retries: 10
  }
});

const consumer = kafka.consumer({ groupId: 'notification-group' });
const topic = 'stock-alerts';

// --- Servir o Painel ---
app.get('/panel', (req, res) => {
  res.sendFile(path.join(__dirname, 'public', 'index.html'));
});
app.use(express.static(path.join(__dirname, 'public')));


// --- Lógica do WebSocket ---
io.on('connection', (socket) => {
  console.log('Painel conectado');
  socket.emit('statusUpdate', { kafkaStatus, processedEventCount });
  socket.emit('initialAlerts', lastAlerts);
  socket.on('disconnect', () => {
    console.log('Painel desconectado');
  });
});

// --- Funções Auxiliares ---
const updatePanel = (alert) => {
  processedEventCount++;
  lastAlerts.push(alert);
  if (lastAlerts.length > 50) {
    lastAlerts.shift();
  }
  io.emit('newAlert', alert);
  io.emit('statusUpdate', { kafkaStatus, processedEventCount });
};

// --- Lógica Principal ---
const run = async () => {
  try {
    console.log('Conectando ao Kafka...');
    await consumer.connect();
    await consumer.subscribe({ topic, fromBeginning: true });

    kafkaStatus = 'CONNECTED';
    io.emit('statusUpdate', { kafkaStatus, processedEventCount });
    console.log('Conectado ao Kafka e inscrito no tópico de alertas.');

    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        const alert = JSON.parse(message.value.toString());

        // Simula o envio de notificação (log detalhado)
        console.log('--- 🚨 NOVO ALERTA DE ESTOQUE 🚨 ---');
        console.log(`Produto: ${alert.nome_produto} (${alert.produto_id})`);
        console.log(`Estoque Atual: ${alert.estoque_atual} (Limite: ${alert.limite_critico})`);
        console.log(`Mensagem: ${alert.mensagem}`);
        console.log(`Severidade: ${alert.severidade}`);
        console.log(`Timestamp: ${alert.timestamp}`);
        console.log('------------------------------------');

        updatePanel(alert);
      },
    });

  } catch (error) {
    console.error('Falha na operação com Kafka:', error);
    kafkaStatus = 'ERROR';
    io.emit('statusUpdate', { kafkaStatus, processedEventCount });
    setTimeout(run, 10000); // Tenta reconectar
  }
};

// --- Iniciar o servidor e a lógica principal ---
server.listen(port, () => {
  console.log(`Notification Service rodando na porta ${port}`);
  console.log(`Painel disponível em http://localhost:${port}/panel`);
  run();
});

// --- Tratamento de Encerramento ---
const gracefulShutdown = async () => {
  console.log('Desconectando do Kafka...');
  await consumer.disconnect();
  server.close(() => {
    console.log('Servidor encerrado.');
    process.exit(0);
  });
};

process.on('SIGTERM', gracefulShutdown);
process.on('SIGINT', gracefulShutdown);
