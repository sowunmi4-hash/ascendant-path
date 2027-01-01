# Two-player roleplay test

Two people share one cultivation scene. A local AI on the host's PC tells the
story. The dice, stats and realms are ordinary code in `rules.mjs`, so the AI
can describe a breakthrough but can't grant one.

Everything runs on the host's PC. It doesn't use Supabase, Vercel or the live
site, and nothing in this folder is published by Netlify.

## Start it

1. Install Node.js 22.13 or newer. There are no packages to install.
2. For invites, install `cloudflared` (`winget install Cloudflare.cloudflared`)
   or put `cloudflared.exe` in this folder. No Cloudflare account is needed.
3. Start your local AI server (Ollama, LM Studio, llama.cpp or another
   OpenAI-compatible one).
4. Double-click `start.bat` and open the private link it prints.

To change a setting, copy `config.example.json` to `config.json`.

- **`aiModel`**: if empty, the game only uses a model Ollama already has in
  memory. Otherwise it lists the models it found and waits for you to choose, so
  it never loads a large model by itself.
- **`gpuMaxPercent`, `cpuMaxPercent`, `minFreeMemoryGB`**: the story waits
  while the PC is busier than this. The graphics card check needs an NVIDIA card.
- **`pauseFile`**: the path of a file. While that file exists the story waits,
  and a reply being written is dropped and written again later.
- **`publicUrl`**: your own fixed address, if you have one, instead of the
  temporary link.

## Good to know

- These checks happen before each reply. Once a reply has started, only the
  pause file stops it early, and the AI server uses whatever power it is
  set up to use. Replies are written one at a time.
- The temporary link changes whenever the game restarts. Open the scene and
  press "New link for ..." to let your friend back in with the same cultivator.
  Cloudflare offers these links for testing only, with no uptime promise.
- Your own link contains your host key. Don't share it.
- The save file is `data/roleplay.db`. Only `store.mjs` touches it, so moving to
  an online database means replacing that one file.

## Rules

- **Test**: roll a d6, plus 0 to 2 for the stat. 5 or more succeeds, 3 or 4
  succeeds at a cost, and less fails. Success adds 5 to the stat, a cost adds 2.
- **Breakthrough**: opens after 3 successes and uses The Ascendant Path's own
  tribulation formula. Each attempt uses up the 3 successes.

Run the tests with `npm test`.
