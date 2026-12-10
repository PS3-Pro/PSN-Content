# PSN-Content — registro de continuidade

Atualize este arquivo em cada rodada. Leia AGENTS.md e confira o HEAD remoto antes de iniciar.

## Estado atual — 2026-12-10
- Última versão de código confirmada: **V679**.
- Commit: [2e83aa9 — V679: reduce forced reflows in Browse filtering](https://github.com/PS3-Pro/PSN-Content/commit/2e83aa909a446d44ea2d1bafc4313455651392d4).
- Objetivo: reduzir travamentos e forced reflows sem alterar a experiência visual; foco atual em Browse/Store e seu filtro A–Z.

### V679 — alterações confirmadas pelo diff
- Adia a leitura de dimensões do filtro de letras até um arraste horizontal real, evitando flush de layout no clique comum.
- Captura a geometria dos cards antes de editar campo de busca, alfabeto e toolbar; reaproveita o snapshot em applyFilters para reduzir leituras após escritas.
- Evita renderização antecipada redundante do filtro de letras.
- Usa textContent em verificações de estado Loading que não exigem layout.
- Distingue valores nulos de posições de scroll válidas antes de restaurar histórico.
- Arquivos: `files/website/modern-single.html`, `files/website/modern.html` e `files/website/modern-assets/catalog-and-home.8786fb58.js`.

### Validação
- O commit e seu diff foram confirmados no GitHub durante a criação deste registro.
- Não há medições numéricas antes/depois recuperadas nesta sessão; não inferir ganhos de FPS ou declarar testes que não foram refeitos.

### Próxima rodada — V680 (se houver mudança validada)
1. Abrir o Modern unificado e localizar o console/painel de desempenho novo, incluindo StayFast. Executar captura real, sobretudo durante Browse, A–Z, scroll e resize.
2. Identificar os maiores engasgos e forced reflows restantes pelos logs e traces; reproduzir antes de corrigir.
3. Auditar outras listas (My Games, Wishlist, Favorites, Home, carrosséis) para padrões equivalentes, sem aplicar substituições cegas.
4. Fazer uma rodada coerente de alterações, validar o Modern modular e unificado, registrar evidências e publicar na branch autorizada somente se os critérios de AGENTS.md forem satisfeitos.

## Modelo para cada nova versão
- Versão, data, commit e branch:
- Gargalo reproduzido e cenário:
- Alterações e arquivos:
- Métricas antes/depois e condições do teste:
- Testes funcionais/visuais e builds:
- Limitações ou pendências:
- Próximo foco:
