{% docs pl_final %}
Patrimônio líquido do fundo no **último dia com informe do mês**. É uma medida de **estoque**
(semi-aditiva): pode ser somada entre fundos, mas **não** entre meses. Em BI, use o último mês do
período (ver `bi/powerbi/measures.dax`, medida `PL Final`).
{% enddocs %}

{% docs captacao_liquida %}
Captação menos resgate no período. Positiva = entrou mais dinheiro do que saiu. É uma medida de
**fluxo** (aditiva): soma entre fundos e entre meses.
{% enddocs %}

{% docs rentabilidade_mes %}
`cota de fechamento do mês / cota de fechamento do mês anterior - 1`. É calculada **só** quando o mês
anterior é imediatamente anterior (lacuna de meses não gera retorno enganoso) e quando as duas cotas são
positivas. Cota menor ou igual a zero é defeito de dado: a rentabilidade fica `NULL` e o teste
`assert_quota_is_positive` sinaliza. É uma razão sem unidade: **não some nem faça média simples**; para
agregar, pondere pelo patrimônio (medida `Rentabilidade Ponderada` no Power BI).
{% enddocs %}

{% docs fundo_cnpj %}
CNPJ do fundo ou da classe, só dígitos (14). Chave de junção entre informe diário e cadastro.
{% enddocs %}

{% docs gestor_chave %}
Chave estável do gestor. Para pessoa jurídica é o CNPJ; para pessoa física é um **hash** do CPF.
O CPF em si nunca sai do dataset `raw` (LGPD: minimização de dados).
{% enddocs %}
