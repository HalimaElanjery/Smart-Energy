# Dashboard Smart Energy

Interface React, TypeScript, Vite, Tailwind CSS et Recharts. Axios appelle les
routes FastAPI via le proxy local de Vite. Stream correspond à
`REPLAY_SIMULATION`, un rejeu historique.

## Démarrage sous PowerShell

Node.js 20.19+ ou 22.12+ est nécessaire. Depuis la racine du projet, lancer
le backend dans un premier terminal.

```powershell
Set-Location D:\smart-energy
.\.venv-dashboard\Scripts\python.exe -B -m uvicorn app.main:app --app-dir backend --host 127.0.0.1 --port 8000
```

Dans un deuxième terminal

```powershell
Set-Location D:\smart-energy\frontend
npm.cmd ci
npm.cmd run dev
```

Ouvrir http://127.0.0.1:5173/. La compilation de production se lance avec
`npm.cmd run build`. Le proxy Vite attend FastAPI sur le port 8000.

## Organisation

- `src/api.ts` contient les types des réponses et le client Axios.
- `src/components/` contient la navigation, les graphiques, les filtres et les tableaux.
- `src/pages/` contient les six vues.
- `src/styles.css` définit le thème et les adaptations aux petits écrans.

Les filtres temporels de la synthèse portent sur les KPIs. Les graphiques de
synthèse et les analyses tarifaires utilisent toute la source choisie. Les
profils horaires agrègent les lignes par heure pour le graphique. La vue des
foyers affiche un graphique limité à la page courante.
