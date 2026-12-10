# PSN-Content — instruções de desenvolvimento

## Continuidade entre sessões
- Antes de alterar código, leia este arquivo, WORKLOG.md e os commits recentes da branch de trabalho. O GitHub é a fonte da verdade; não confie apenas no histórico de chat nem em ZIPs antigos.
- Confirme a versão mais recente publicada, o estado dos arquivos e o objetivo pendente. Não sobrescreva alterações novas do proprietário.
- Em cada rodada registre em WORKLOG.md a versão, mudanças, arquivos, evidências dos testes, limitações e próximo foco. Atualize o registro junto da entrega sempre que possível.
- Identifique versões sequenciais (V680, V681, etc.) somente para mudanças reais. Não incremente por uma revisão sem mudança. Commits de documentação não são novas versões.

## Desempenho — medir antes de otimizar
- Use o console/painel de diagnóstico de desempenho já implementado no Modern (incluindo StayFast e as ferramentas de captura de engasgos/reflows disponíveis na versão atual). Localize os comandos reais no código; não invente APIs.
- Abra de fato `files/website/modern-single.html` no navegador para testar a versão unificada e, quando possível, valide também `files/website/modern.html` com seus assets. Use servidor local quando necessário.
- Reproduza operações reais: scroll vertical/horizontal, carrosséis, filtros A–Z e tamanho, pesquisa, navegação entre seções, resize, abrir/fechar modais, alternar blur e revisitar listas.
- Registre baseline e pós-alteração em condições comparáveis; quando possível, teste CPU desacelerada, cache frio/quente e viewport desktop/mobile. Examine duração de frames, FPS, p95, piores frames, long tasks/LoAF, forced style/layout (reflows), layout shifts, paint e atividade fora da tela. Correlacione o engasgo com a função ou evento responsável, apoiando-se no painel e nos traces do navegador quando disponíveis.
- Priorize reduzir leituras de layout após escritas, trabalho redundante em DOM, filtros/renderizações, tarefas offscreen, listeners, timers e alocações; reutilize caches com invalidação correta. Preserve medidas e estado visual em suspensões.
- Não simule um teste como se tivesse sido executado. Se o ambiente, arquivos, console ou autenticação impedirem validar um cenário, documente a limitação. Quando o navegador local estiver indisponível, o proprietário autoriza publicar mudanças pequenas e reversíveis após pré-validação de sintaxe, lógica, diff e consistência das builds, e imediatamente verificar no navegador remoto a versão efetivamente servida e repetir os testes antes/depois. Não use esse fluxo para mudanças de alto risco. Se o deploy ou teste remoto estiver pendente, registre e priorize-o antes de empilhar novas versões.

## Objetivo prioritário — rapidez real, sem compensações artificiais
- Otimize o site inteiro, não apenas a página do último bug. Use o navegador e o painel de debug para percorrer Home, Browse/Store, My Games, Wishlist, Favorites, Trending, Franchises, Revived Servers, Social/Chat, Notifications, Settings, Rewards, Admin e modais, conforme acesso e relevância. Registre os cenários testados e os inacessíveis.
- Mantenha a interface visualmente idêntica, sem perda de qualidade, sem flashes, saltos, animações interrompidas ou redraw perceptível.
- Não mascare gargalos com esperas artificiais, timeouts arbitrários, debounce excessivo, atrasos na resposta a cliques, atualização tardia de estado ou carregamento visivelmente atrasado. Meça o caminho crítico, faça menos trabalho e entregue a resposta imediatamente. Divida ou escalone somente trabalho genuinamente não crítico, sem atrasar conteúdo/interação necessários nem criar estado obsoleto.
- Modularize por responsabilidade/rota/funcionalidade: inicialize, carregue e execute módulos apenas nos lugares e momentos em que são realmente necessários. Evite boot global, listeners, observers, timers, loops e consultas de recursos de funcionalidades inativas. Preserve preloads úteis, caches, inicialização idempotente, descarte seguro e retorno rápido à seção. Não troque trabalho inicial por uma espera perceptível na primeira interação.
- Para cada otimização, confira o efeito sobre latência de interação, renderização, atualização de dados, custo de inicialização, navegação e regressões. Não deixe trabalho pendente acumulando ou recursos inativos consumindo CPU.
- Em cada rodada, procure causas reais de engasgos, reflows e tarefas longas nos logs do debug e nas capturas do navegador. Corrija a causa, volte ao mesmo cenário e compare. Abra outras seções e repita; não se limite a análise estática.

- Prioridade especial: torne fluidas as trocas de abas, subabas, itens, filtros e seções (entrada/saída, mudança de seleção e retorno). Meça a interação completa e elimine reflows, paints e trabalho redundante durante as transições, preservando fielmente animações, blur, cores, dimensões, duração e resposta imediata. Não substitua transições por cortes nem introduza esperas ou estado atrasado.

- Investigue a animação dupla intermitente Library → Online observada no navegador remoto; no PC do proprietário estava normal. Tente reproduzir alternando abas várias vezes; confirme a causa (entrada view-online e subview-online-featured/revived podem coincidir) antes de modificar. Preserve o efeito original quando se alterna dentro de Online.

## Modern e compatibilidade
- Mantenha os dois Modern sincronizados: `files/website/modern-single.html` (unificado) e `files/website/modern.html` (modular), incluindo os assets relevantes em `files/website/modern-assets/`. Identifique e siga o processo de geração/hash/cache existente; confirme a correspondência e a integridade antes de entregar.
- Preserve identidade visual, animações, blur (ON/Auto/OFF), comportamento mobile e desktop, caches, skeletons, filtros, histórico, posição de scroll e estado de navegação. Não elimine funcionalidades apenas para obter números melhores.
- Priorize fluidez em computadores de baixo desempenho. Otimizações devem funcionar também no mobile, incluindo telas dobráveis. Não altere Classic ou servidor sem necessidade e escopo autorizado.
- Teste regressões funcionais e visuais no trecho alterado, sintaxe, consistência das duas builds e referências dos assets. Revise o diff e evite mudanças alheias.

## Publicação e trabalho autônomo
- Autorização permanente e explícita do proprietário (reiterada em 10/12/2026): nas sessões de desenvolvimento do PSN-Content, criar commits, fazer push direto para a branch main e publicar as versões validadas pelo GitHub Pages, sem solicitar novamente uma autorização de rotina a cada versão ou novo chat. Aguardar o deploy e validar em produção antes da próxima versão. Esta autorização não dispensa as verificações técnicas nem substitui confirmações obrigatórias impostas pela plataforma; respeite limites específicos de cada tarefa.
- Sempre verifique o HEAD remoto antes de escrever. Não use force-push, não apague mudanças alheias e não publique em caso de conflito, regressão conhecida ou pré-validação insuficiente. Se detectar regressão funcional/visual ou piora significativa de desempenho após deploy, reverta por novo commit sem sobrescrever mudanças concorrentes; confira novamente a versão servida e teste. Resultados neutros, inconclusivos ou pequenas oscilações de benchmark não justificam reversão de uma otimização tecnicamente fundamentada e funcionalmente validada; registre a incerteza sem alegar ganho medido.
- Não altere dados de produção, segredos, credenciais, configuração de deploy ou serviços externos fora do escopo. Não teste com operações reais destrutivas.
- Ao concluir uma rodada, informe o commit, o que foi medido, limitações e o próximo passo. Se não houver melhoria defensável, não crie uma versão só para preencher a agenda.
