# PSN-Content — registro de continuidade

Atualize este arquivo em cada rodada. Leia AGENTS.md e confira o HEAD remoto antes de iniciar.

## Estado atual — 2026-12-10
- Última versão publicada: **V682** (ambas builds servidas e cenários de Browse/Library/Online testados após recuperação do login; gargalos de desempenho persistem, ver registro no fim).
- Commit de código vigente: [144ee0d — V682: reduce forced layout reads in Browse and navigation toolbar](https://github.com/PS3-Pro/PSN-Content/commit/144ee0dedc9fa6c726fd82d1a97149fe1405b2a1).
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

### Próxima rodada de desempenho — V682 (se houver mudança validada)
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

## Rodada manual de diagnóstico — 2026-12-10, 01:15 BRT (V679)
- Fonte local V679 conferida contra o GitHub (SHA-256 idêntico do unificado); HEAD de documentação 3dcc9ee. Nenhuma nova versão de código nesta rodada.
- Navegador remoto real: Modern modular publicado com `?psnperf=1`, perfil Tester. Captura nativa Home → Store/Browse e cliques A, B, C, duração 27.8 s: 955 frames, 34.3 FPS, p95 50.0 ms, pior 450 ms; 35 LoAF, blocking 811.9 ms, layout forçado atribuído 687.4 ms; 20 long tasks/1871 ms. Sem scroll nesta captura. Inclui intervalos entre ações; não comparar diretamente com outro roteiro.
- Deep reflow de 12 s, Browse D/E/F: 41.097 leituras instrumentadas; 7 leituras ≥25 ms. Pontos concretos: `readTargetAnimations → flushTargetSync` no IntersectionObserver (getAnimations 39.8/26.2 ms, .game-img-container); `psnScrollFrameValue → updateScrollButtonsVisibility` (scrollTop 31.2/31.1/29.7 ms); `getBrowseMotionViewportRect → captureBrowseMotionLayout → setLetterFilter` (getBoundingClientRect 31.2/28.2 ms). A instrumentação profunda pode alterar timings; usar captura nativa para comparação.
- Atribuição da captura nativa: `loadStore` 117.4 ms forced e `settle` 103.4 ms forced em catalog-and-home.8786fb58.js; callbacks de clique 258.6 ms forced no total (4 chamadas). Não atribuir todo o custo do flush à função leitora sem investigar escritas anteriores.
- Próximo foco: investigar cancelBrowseMotionAnimations antes da leitura da geometria (preservar posições e animação); rastrear quem suja o layout antes de getAnimations e scrollTop; avaliar layout flush repetido no mesmo frame e batelada de leituras/escritas. Otimizar sem alterar visual, ritmo, latência ou estado.
- Limitação: Chromium local não iniciou por ausência do executável real. Navegador cloud acessou a build publicada e o debug; ainda não validou código candidato local/unificado. Não publicar alteração sem uma estratégia de teste suficiente. Use o navegador remoto com controles reais do painel e busque ambiente local funcional para comparar candidato antes/depois.

## V680 — skeleton da Gallery (Online / Featured)
- Escopo: apenas Gallery. Tiles mantêm as dimensões responsivas já existentes; o fundo skeleton aparece enquanto a imagem aguarda carregamento e a transição de handoff evita repetir a animação lateral. Imagem já carregada mantém a animação original. Carregamento com erro, retorno à tela e preferência por movimento reduzido têm limpeza explícita.
- Modern unificado e modular sincronizados; novos assets `styles-before-case.de3b4b70.css` e `catalog-and-home.ecd68e2c.js`, hash conferido e referências atualizadas. Assets antigos preservados para clientes em transição.
- Validação pré-publicação: sintaxe do JS modular, identidade do trecho entre builds, 9 tiles idênticos, testes de lógica de carregamento lento, cache, erro, saída, offscreen, movimento reduzido e limpeza da animação; diff sem erros. Chromium local indisponível (instalação oficial bloqueada pelo ambiente); validação visual da build nova precisa ser feita no navegador remoto após disponibilização. Nenhum ganho de desempenho alegado para esta correção de UI.
- Próximo foco de desempenho: continuar investigação de reflows com a captura de V679 acima.

### Verificação pós-publicação e prioridade de transições — 2026-12-10, 01:26 BRT
- V680 publicada na main: ea3d4d4078c2dce0447ebd87f1535e3ae1e66a79. Após dois reloads, navegador remoto ainda servia V679 (hashes 08a78431/8786fb58). Próxima rodada: confirmar de3b4b70/ecd68e2c antes de testar Gallery, inclusive carga lenta/cache/retorno à aba; repetir testes de performance e registrar. Não empilhar versões sem essa verificação.
- Animação dupla intermitente Library → Online observada pelo usuário na janela remota, mas normal no PC dele. Hipótese do código: switchView chama restartEntryAnimationWithoutReflow(view-online), view-enter .4s, e showOnlineSection chama restartEntryAnimationWithoutReflow(subview-online-featured/revived), online-view-enter .5s. Confirmar a causa antes de alterar e preservar animações de subabas.
- Captura real V679 (perfil Tester, Home → Library e três alternâncias Library/Online): 21.7 s, 891 frames, 41.1 FPS, p95 50 ms, max 399.8 ms, 27 LoAF, 196 ms layout forçado, 5 long tasks/298 ms; settle 118.3 ms forced (4 chamadas) e onclick 54.7 ms. Não confirmou visualmente duplicação nessa captura, porém frame de 298 ms no contexto Library → Online. Repetir roteiro e comparar após correção.
- Usuário autorizou pequenas alterações pré-validadas seguidas de teste remoto pós-deploy quando não houver Chromium local. Se regressão, corrigir/reverter por novo commit. Priorizar troca fluida de abas/itens em todo o site mantendo visual e resposta imediata.

### V680 — validação pós-deploy concluída (01:35 BRT)
- GitHub Pages run 48472241909 concluído com sucesso; navegador remoto recarregado e confirmou hashes de3b4b70/ecd68e2c. Não era mais a V679.
- Teste real perfil Tester, Online → Featured: 9 tiles com skeleton antes de carregar, reservas de 176 × 113 px. Imagens visíveis carregaram e o skeleton saiu; scroll pelo carrossel até o fim, observada transição e ao final todas as 9 imagens completas, naturalWidth 1280, opacity 1 e zero skeletons. Visual da Gallery preservado, incluindo decoração sazonal. Retorno Library/Online testado. Proprietário também testou na janela remota e relatou que o comportamento de animação dupla não ocorreu mais; manter observação, não alegar correção causal (V680 não alterou animação externa da aba).
- Captura de 30 s na V680 (Home → Online, scroll Gallery, Library/Online): 1604 frames, 53.5 FPS, p95 33.3 ms, max 283.3 ms, 24 LoAF, forced layout 166.6 ms, 4 long tasks / 239 ms. Roteiro distinto da captura V679 de Library/Online; não usar como prova de ganho comparativo. Continuar investigação de settle, callbacks de navegação e leituras de layout; medir roteiro idêntico antes/depois.
- Próxima rodada: V681, focada em gargalos reais de troca de abas e filtros. Não remover a animação Online à toa; o comportamento duplo não foi reproduzido pelo usuário na V680. Continue testando as duas builds e aguarde finalização do deploy antes de mudar novamente; agrupe WORKLOG com commits de código quando possível para evitar cancelar o GitHub Pages.

## V681 — eliminar entrada dupla Library ↔ Online
- V680: 5 ciclos reais Library → Online → Library, todos os 5 mostraram simultaneamente `view-online.anim-up` (view-enter) e `subview-online-featured.anim-up` (online-view-enter). Captura 30s: 902 frames, 30.1 FPS, p95 50 ms, max 133.4 ms, 58 LoAF, forced layout 423.8 ms, 5 long tasks / 294 ms. Novo teste com 10 trocas de abas confirmou também `view-library.anim-up` + `subview-games.anim-up` em ambas as entradas Library. Outras abas mostraram somente uma entrada; usuário esclareceu que o relato era nas repetições Online ↔ Library.
- Corrigido somente o caminho de entrada principal de Online e Library quando o callback síncrono showOnlineSection/showLibrarySection já anima a subview: cancelamento/invalidação da animação genérica do contêiner; animação específica da subview, duração, saída e efeitos de cards permanecem intactos. Outros caminhos não alterados; preservado fallback sem callback.
- Pré-validação: sintaxe, diff, sincronismo dos dois Modern e sete casos simulados (Online, Library, Home, Store, Social e fallbacks). Novo asset catalog-and-home.d76cb19d.js; hashes conferidos. Validação visual pós-deploy ainda necessária: repetir pelo menos cinco ciclos Library ↔ Online, confirmar apenas uma animação de entrada em cada, testar Featured e My Games, repetir captura 30 s e registrar. Não alegar melhoria numérica sem comparação equivalente.

### V681 — validação pós-deploy concluída (01:46 BRT)
- Pages run 48473859290 success; confirmado no navegador o hash d76cb19d. Perfil Tester.
- Teste real após publicação: 5 ciclos Library ↔ Online com Perf debug, mais 5 ciclos sem captura, total 20 entradas. Em todas as 20 somente a subview correta tinha anim-up (Featured online-view-enter ou My Games view-enter); nenhum contêiner view-online/view-library anim-up e nenhuma aba errada visível. Teste adicional My Games ↔ Favorites e Featured ↔ Servers; subabas acessíveis, Servers manteve online-view-enter. Não alterou as outras abas.
- Captura V681 de 30s, cinco ciclos: 943 frames, 31.5 FPS, p95 50 ms, max 200 ms, 49 LoAF, 321.1 ms forced layout, 6 long tasks / 311 ms, blocking 1.1 ms. V680 no teste similar: 30.1 FPS, 58 LoAF, 423.8 ms forced, max 133.4 ms, 5 long tasks/294 ms. Menos reflow e frames longos observados; pior frame aumentou e a amostragem das classes foi mais frequente na V681. Não alegar melhoria universal de FPS. Próxima rodada V682: investigar settle/exit e reflows de Browse mantendo animações.

## V682 — menos leituras pós-escrita em filtros e restauração da toolbar (2026-12-10)
- Base conferida na main: f205bba9 (atualização de catálogo; código V681). Modern modular publicado confirmou asset d76cb19d; Tester, Home → Store/Browse → A/B/C → tamanho → nome. Captura nativa V681 30.0 s: 978 frames, 32.6 FPS, p95 50 ms, max 483.3 ms, 35 LoAF, 1250 ms blocking, 1132.1 ms forced layout, 20 long tasks/2293 ms. Sem scroll; inclui tempo entre cliques. Atribuições: onclick 493.7 ms forced (5); callback no offset 812931 (settle da ordenação, inclusive pedido seguinte) 291.6 ms; loadStore 126.1 ms; settle da navegação 102.9 ms.
- Deep reflow V681, Browse D/E/F: 41076 leituras, 5 ≥25 ms; getBrowseMotionViewportRect → captureBrowseMotionLayout → setLetterFilter 47.6/28.2 ms; scrollTop → psnScrollFrameValue → scroll-buttons no flushPsnScrollFrame 34.7/31.2/28.5 ms. Não atribuir toda a sujeira do layout à leitura. Modern unificado também aberto no navegador remoto, login Tester, Browse e filtros A/B/C funcionando, 48 cards montados. Console nativo lido; trace completo DevTools Performance não disponível pela interface remota.
- Alteração: snapshot integral (até 56 cards) usa offsets independentes do transform; mede antes de cancelar animações translate-only, remove leitura de gridTemplateColumns e WeakMap não usados. Para listas maiores, preserva cancelamento antes da busca geométrica por viewport; não altera posição/duração dos efeitos. Restauração da toolbar evita scrollTop nos destinos sem toolbar; nos demais, usa uma medição antes de escrever a classe de restauração, preservando flush intencional do estilo para não reintroduzir flashes. Causa geral dos demais reflows/settle continua em investigação.
- Pré-validação: node --check do novo asset; SHA-256 fa9c8b33a696397042560c8fc081f8b63353e39a8ac5e19062a36128345ce8ea, cópia inline idêntica e referência modular conferida; diff sem erros e asset anterior retido. Testes isolados de lógica: 6 tamanhos de snapshot (0/1/48/56/57/100), 3 guardas (hidden/sort/reduced), 192 combinações de toolbar/viewport/scroll/estado/commit; equivalência de resultados com V681, ordem de leitura/cancelamento e número de leituras verificados. Não são medições de browser. Chromium local continua sem executável; seguir exceção de publicação pequena/reversível autorizada em AGENTS.md, testar imediatamente o deploy remoto.
- Pós-deploy pendente: confirmar fa9c8b33 e novo inline servido, repetir roteiro A/B/C, tamanho/nome e Deep D/E/F em condições comparáveis; testar scroll, toolbar, Online/Library e filtros em ambas builds. Não alegar ganho de FPS antes de medir. Não iniciar V683 antes de validar V682.


### V682 — verificação parcial pós-deploy (2026-12-10, 09:33 BRT)
- GitHub main confirmou 144ee0d; arquivo AGENTS.md e WORKLOG.md locais idênticos aos blobs remotos. Asset local SHA-256 fa9c8b33a696397042560c8fc081f8b63353e39a8ac5e19062a36128345ce8ea.
- Navegador remoto real abriu modern.html?psnperf=1 (HTTP 200; script catalog-and-home.fa9c8b33.js confirmado) e modern-single.html?psnperf=1 (trecho inline exclusivo da V682 confirmado); Perf debug presente nas duas builds.
- Perfil Tester, tentativa no modular: diálogo 'Login service offline / Unable to sign in'; console '[AUTH] Temporary connection loss during sign-in. Waiting for reconnection.' Não foi possível acessar as seções autenticadas para capturar A/B/C e tamanho/nome, Deep D/E/F, scroll/toolbar e transições. Não concluir indisponibilidade geral do servidor a partir do navegador remoto. Chromium local continua com wrapper, mas sem binário /usr/lib/chromium/chromium.
- Nenhuma alteração de código, nenhuma V683 e nenhuma métrica pós-deploy alegada. Próximo passo: retomar testes assim que o login Tester estiver acessível e só depois decidir a V683 conforme AGENTS.md.


### V682 — reteste pós-reinício do servidor (2026-12-10, 09:50–09:58 BRT)
- Proprietário reiniciou servidor e atualizou endpoints.json (HEAD b79dec7; nenhuma mudança nos Modern). Tester entrou nas duas builds publicadas. Aviso de conteúdo fechado via Continue.
- Browser real, modular, captura nativa de 30s Home→Store/Browse→A/B/C→tamanho→nome: 932 frames, 31.1 FPS, p95 50ms, max 516.4ms, 41 LoAF, 1103ms blocking, 1163.1ms forced layout, 24 long tasks/2438ms. V681 roteiro similar: 32.6 FPS, 978 frames, p95 50ms, max 483.3ms, 35 LoAF, 1250ms blocking, 1132.1ms forced, 20 long tasks/2293ms. Reduziu blocking observado e callback onclick (493.7→412.4ms forced, 5 chamadas), mas o total de reflow não melhorou; diferenças de timing/cache/browser e clique impedem atribuição causal. Não declarar ganho global. Maior custo: offset 812931, 469.5ms script/417.4ms forced num frame 497.8ms; mapeado ao callback do timer de settle que finaliza a sessão e executa próxima solicitação de sort. Código real runPsnSortCardFlip, não é tempo do cancelamento isolado.
- Deep Reflow modular D/E/F: 12.0017s, 4417 leituras medidas/5 ≥25ms (inclui leitura do runner de browser, não código do site). getBrowseMotionViewportRect→captureBrowseMotionLayout→setLetterFilter 44.3/32.8/29.5ms; readTargetAnimations→flushTargetSync getAnimations do .game-img-container 28.5ms. V681 teve 41076 leituras instrumentadas; volume não diretamente comparável e não prova ganho. Deep adicional ordenação isolada por tamanho: 12.0015s, 40292 leituras/2 ≥25ms, scrollTop 43.1ms em runPsnSortCardFlip:16581 e getClientRects 32.9ms em :16429; LoAF 265.8ms, onclick 111.5ms forced, frame 423.6ms sem script atribuído.
- Funcional: modular 48 cards, letras A–F, tamanho/nome, scroll até 1731px, Library/My Games e Online/Featured; unificado 48 cards, A/B/C, tamanho→nome (ordem A–Z confirmada após finalizar efeito, primeiros títulos Cabela’s African Adventures, Cabelas Big Game Hunter - Pro Hunts, Call of Duty 3), scroll até 1731px, Library/Online acessíveis. Rolagem de retorno não confirmada no unificado na amostra imediatamente após comando; não declarar teste visual exaustivo. Nenhum download ou operação destrutiva. Não houve trace DevTools completo nem teste mobile/CPU throttling.
- Próximo foco V683: reduzir leitura scrollTop pós-escritas em runPsnSortCardFlip (apenas Browse primeiro; grid já usa content-visibility:visible), reaproveitar leitura no estágio após render/collect antes de inserir ghosts e alterar classes; preservar scroll anchoring e cancelamento por scroll. Auditar validação getClientRects e caminho de settle/nextRequest antes de mudar. Para getAnimations dos cards, investigar psnCoverSkeletonSweep conhecido e caminho existente statusCssRecords/CSS pause; não assumir que este foi o animationName sem evidência; preservar shimmer e offscreen. Não mudar duração/cortes ou empilhar versão sem teste. Nenhuma nova versão de código nesta rodada.


## Infra — Pages com checkout e publicação seletivos (2026-12-10)
- Diagnóstico: Pages automático, workflow dinâmico 48544334372 (V682), gerou artefato de 1.787.541.119 bytes; upload 50,35s, Jekyll geração 6,34s. Repositório analisado: 41.102 arquivos; 40.751 em covers, avatars, themes, cheats e catalog-archive.
- Novo .github/workflows/pages-optimized.yml: gate de diff blobless ignorando commits exclusivamente de documentação e pastas Raw; checkout esparso mantém todos os demais caminhos, inclui banners, índices de LaunchBox, Libretro, manuais, assets, backup e interface Classic. Mantém Jekyll para preservar página inicial, valida caminhos obrigatórios antes/depois, publica README e disponibiliza pages-build.json com SHA do checkout. Não cancela deploy em execução por alterações Raw/documentação. Nenhum arquivo pesado removido da main, nenhuma mudança nos Modern, Classic nem URLs Raw atuais.
- Auditoria estática do Classic, Modern e módulos atuais confirmou uso de Raw para capas (inclusive comprimidas PSP/PS3), avatares, temas; cheats via API e Raw; catálogo archive não referenciado pelos Modern atuais. Endereços Pages de banner, LaunchBox, Libretro, manuais, e transparent.html permanecem no artefato. URLs externas antigas que apontem diretamente às cinco pastas excluídas via github.io deixarão de servir após ativação; URLs Raw continuam intactas. Nenhum uso direto dessas pastas pelo caminho Pages encontrado nas builds auditadas.
- Pre-validação local: YAML/Bash, 15 casos gate (incluindo pushes mistos, caminhos críticos, updates raw), sparse checkout em fixture com todos 351 caminhos restantes e amostras das 5 pastas omitidas. Nenhuma alegação de tamanho final/tempo reduzido antes do build real.
- Ativação pendente: mudar Settings → Pages → Source de branch para GitHub Actions; o gate não publica enquanto build_type não for workflow. Executar Deploy optimized GitHub Pages manualmente, confirmar sucesso e pages-build.json, medir artefato/tempo e validar interfaces e mídias. Se falhar, voltar Source para Deploy from a branch / main / root; arquivos originais continuam na main. Não iniciar V683 antes de confirmar novo deploy e integridade das páginas. Não modificar outras Actions.

- Ativação: adicionado teste pré-publicação de todos os caminhos JS/CSS explícitos do Modern modular. YAML/Bash válidos e 16 referências confirmadas na árvore atual. Primeiro push de ativação após mudança de Source; aguardar resultado real e verificar marker antes de V683.
