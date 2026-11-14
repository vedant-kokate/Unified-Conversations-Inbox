import { sql } from '../src/db.js';
import { migrate } from '../src/migrate.js';

await migrate(sql);
await sql.end();
