import Fastify from 'fastify';
import { healthRoutes } from './routes/health';

const app = Fastify({
  logger: true,
});

// Register routes
app.register(healthRoutes, { prefix: '/api' });

// Graceful shutdown for systemd / PM2 restarts
const closeGracefully = async (signal: string) => {
  app.log.info(`Received ${signal}, closing server...`);
  await app.close();
  process.exit(0);
};

process.on('SIGINT', () => closeGracefully('SIGINT'));
process.on('SIGTERM', () => closeGracefully('SIGTERM'));

const start = async () => {
  try {
    const port = Number(process.env.PORT) || 3000;
    const host = process.env.HOST || '127.0.0.1';

    await app.listen({ port, host });
  } catch (err) {
    app.log.error(err);
    process.exit(1);
  }
};

start();

