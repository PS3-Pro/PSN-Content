# Coletor de capas

Copie também a pasta oculta `.github`. Em **Actions → Cover Collector → Run workflow**, use a branch main.

- **audit** confere as duas pastas do checkout e lista os arquivos ausentes. Não busca imagens.
- **preview** cria o artefato cover-report com audit.tsv, summary.json e os JPGs em suas pastas. Confira a arte, o console, a edição e a região.
- **apply** coleta novamente o intervalo selecionado e envia os arquivos aceitos para main. Em seguida chama Update Covers & Blacklist Index. O intervalo pode mudar após qualquer atualização do acervo. Use somente quando quiser importar automaticamente. Para importar exatamente uma seleção revisada, copie apenas os JPGs escolhidos do preview para o mesmo caminho no repositório, sem substituir existentes. O fluxo de índices atual dispara com mudanças em compressed.

O limite padrão é 20 IDs por rodada. O offset conta pendências, não títulos já completos. Comece em 0. Avance sobre rejeitados e volte a 0 depois de importar. Imagens consultadas ficam no cache de Actions enquanto disponível. Respostas 404 e 410 são lembradas por 14 dias. Limite de requisições interrompe a coleta.

O relatório lê games.tsv e demos.tsv, incluindo pending, uma vez por Title ID. Uma pasta ICON0 não equivale a capa. A blacklist continua com a função anterior. Um arquivo já presente nunca é substituído. Quando falta somente a miniatura, a arte local tem prioridade. Para as demais o coletor tenta capas frontais pelo serial e região do PSX DataCenter e o diretório default do projeto nassau-tk/ps2-covers para PS2. A Store é consultada por Content ID regional, sem usar imagens quadradas como capas verticais. Essa ordem só vale para a coleta, não muda as tentativas do site.

O filtro rejeita imagens pequenas, ilegíveis, com transparência relevante, proporções inadequadas ou quase uniformes. Não determina sozinho se um desenho é 3D ou se o catálogo associou o serial certo. Revise os candidatos e os direitos de uso antes de publicar. Não há busca aproximada por nome.

Para executar localmente, use Python 3.12 e Pillow 11 ou superior na raiz de um checkout completo. Rode `python resources/tools/collect-covers.py --limit 20 --offset 0`. Sem parâmetros faz só a auditoria. Mova o diretório cover-report antes de outro lote. Não publique .cover-cache.
