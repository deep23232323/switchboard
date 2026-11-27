# Switchboard

Switchboard is a multi-tenant shared inbox built with Express, MongoDB, Redis, React, Pigeon, and the mock OIDC provider.

## Run locally

1. Start Docker services:

   ```powershell
   npm run up
   ```

2. Install the scaffold:

   ```powershell
   npm run scaffold:install
   ```

3. Start the server and web app in separate terminals:

   ```powershell
   npm run scaffold:server
   npm run scaffold:web
   ```

Open `http://localhost:5173`. Sign in through `/auth/login`.

## Check

Stop the development server before running the harness:

```powershell
npm run check
npm run check:full
```

The harness starts the server using `switchboard.json` and records logs in `.check-logs/`.

Configuration is read from the variables in `.env.example`; no application URL or secret is hard-coded in server code.
