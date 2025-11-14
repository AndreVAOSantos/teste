const express = require('express');
const http = require('http');
const { Server } = require("socket.io");
const { Kafka } = require('kafkajs');
const path = require('path');

// --- Configuração do Básico ---
const app = express();
const server = http.createServer(app);
const io = new Server(server);
const port = 3001;
let kafkaStatus = 'DISCONNECTED';
let processedEventCount = 0;
const lastEvents = [];

// --- Configuração do Kafka ---
const kafka = new Kafka({
  clientId: 'data-ingestion-service',
  brokers: [process.env.KAFKA_BROKERS || 'kafka:9092'],
  retry: {
    initialRetryTime: 300,
    retries: 10
  }
});

const producer = kafka.producer();
const topic = 'stock-updates';

// --- Servir o Painel ---
app.get('/panel', (req, res) => {
  res.sendFile(path.join(__dirname, 'public', 'index.html'));
});
app.use(express.static(path.join(__dirname, 'public')));


// --- Lógica do WebSocket ---
io.on('connection', (socket) => {
  console.log('Painel conectado');
  socket.emit('statusUpdate', { kafkaStatus, processedEventCount });
  socket.emit('initialEvents', lastEvents);
  socket.on('disconnect', () => {
    console.log('Painel desconectado');
  });
});

// --- Funções Auxiliares ---
const getRandomProduct = () => {
  const products = [
    { id: 'PROD001', name: 'Mouse Gamer RGB' },
    { id: 'PROD002', name: 'Teclado Mecânico' },
    { id: 'PROD003', name: 'Monitor Ultrawide 29"' },
    { id: 'PROD004', name: 'Headset 7.1 Surround' },
    { id: 'PROD005', name: 'SSD NVMe 1TB' },
  ];
  return products[Math.floor(Math.random() * products.length)];
};

const generateStockEvent = () => {
  const product = getRandomProduct();
  const isSale = Math.random() > 0.3; // 70% chance de ser venda
  const quantity = isSale ? -Math.floor(Math.random() * 5 + 1) : Math.floor(Math.random() * 20 + 5);
  const type = isSale ? 'venda' : 'reposição';

  return {
    produto_id: product.id,
    nome_produto: product.name,
    quantidade: quantity,
    tipo_operacao: type,
    timestamp: new Date().toISOString(),
  };
};

const updatePanel = (event) => {
  processedEventCount++;
  lastEvents.push(event);
  if (lastEvents.length > 50) {
    lastEvents.shift(); // Manter apenas os últimos 50 eventos
  }
  io.emit('newEvent', event);
  io.emit('statusUpdate', { kafkaStatus, processedEventCount });
};


// --- Lógica Principal ---
const run = async () => {
  try {
    console.log('Conectando ao Kafka...');
    await producer.connect();
    kafkaStatus = 'CONNECTED';
    io.emit('statusUpdate', { kafkaStatus, processedEventCount });
    console.log('Conectado ao Kafka com sucesso.');

    // Publicar eventos a cada 7 segundos
    setInterval(async () => {
      const event = generateStockEvent();

      try {
        await producer.send({
          topic,
          messages: [{ value: JSON.stringify(event) }],
        });
        console.log('Evento publicado:', event);
        updatePanel(event);
      } catch (error) {
        console.error('Erro ao publicar evento:', error);
        kafkaStatus = 'ERROR';
        io.emit('statusUpdate', { kafkaStatus, processedEventCount });
      }
    }, 7000);

  } catch (error) {
    console.error('Falha ao conectar ao Kafka:', error);
    kafkaStatus = 'ERROR';
    io.emit('statusUpdate', { kafkaStatus, processedEventCount });
    // Tenta reconectar em 10 segundos
    setTimeout(run, 10000);
  }
};

// --- Iniciar o servidor e a lógica principal ---
server.listen(port, () => {
  console.log(`Data Ingestion Service rodando na porta ${port}`);
  console.log(`Painel disponível em http://localhost:${port}/panel`);
  run();
});

// --- Tratamento de Encerramento ---
const gracefulShutdown = async () => {
  console.log('Desconectando do Kafka...');
  await producer.disconnect();
  server.close(() => {
    console.log('Servidor encerrado.');
    process.exit(0);
  });
};

process.on('SIGTERM', gracefulShutdown);
process.on('SIGINT', gracefulShutdown);
