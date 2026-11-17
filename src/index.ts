import { startApi } from "@pablosla/core-reader/interfaces/http/express/server";
import { createBmwContainer } from "./composition/container.js";

const container = createBmwContainer();
await container.objectStorage.ensureBucket();
startApi({ app: container.app, host: container.config.HOST, port: container.config.PORT, logger: container.logger, close: () => container.close() });
