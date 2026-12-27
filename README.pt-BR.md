# ⚡ Real Time Wind Farm Operations com MS Fabric

Pipeline de dados **em tempo real** no **Microsoft Fabric (Real-Time Intelligence)** para operação de um parque eólico: ingestão de eventos das turbinas, tratamento em **arquitetura Medalhão (Bronze → Silver → Gold)** com **KQL**, dashboard operacional ao vivo, **alertas automáticos** e relatórios analíticos no **Power BI**.

> Projeto desenvolvido durante o curso **Real-Time Intelligence e KQL com Microsoft Fabric**, documentado e comentado por mim para fins de estudo e portfólio.

---

## 🏗️ Arquitetura

![Arquitetura do projeto](docs/arquitetura.png)

| Passo | Etapa | Descrição |
|---|---|---|
| 1 | **Fonte de dados** | Um **Notebook** (Python) simula a fonte de dados em tempo real (leituras das turbinas) e envia os eventos para o **Custom Endpoint do Eventstream** usando o SDK do **Azure Event Hubs** |
| 2 | **Ingestão e tratamento** | O **Eventstream** grava os eventos em um **Lakehouse** e em um **KQL Database** dentro de um **Eventhouse**, onde os dados passam pelas camadas Bronze, Silver e Gold. A lógica de carga fica em **KQL Querysets** |
| 3 | **Consumo** | **Real-Time Dashboard** para monitoramento ao vivo e **Semantic Model** em **DirectQuery** sobre o KQL Database |
| 4 | **Alertas** | **Activator** dispara alertas a partir do Real-Time Dashboard |
| 5 | **Analytics** | **Relatórios no Power BI** construídos sobre o Semantic Model |

---

## 🧰 Tecnologias

- **Microsoft Fabric**: Eventstream, Eventhouse, KQL Database, KQL Queryset, Lakehouse, Notebook
- **Real-Time Intelligence**: Real-Time Dashboard, Activator
- **Power BI**: Semantic Model (DirectQuery), relatórios
- **Linguagens**: KQL (Kusto Query Language), Python
- **Streaming**: Eventstream Custom Endpoint (protocolo Event Hub), SDK `azure-eventhub` e `semantic-link-labs`

---

## 🥉🥈🥇 Arquitetura Medalhão no Eventhouse

| Camada | Tabela | Conteúdo |
|---|---|---|
| **Bronze** | `RawTurbineEvents` | Eventos brutos como chegam do Eventstream (JSON na coluna `Data`) |
| **Silver** | `CleanTurbineEvents` | Campos extraídos do JSON, tipados e com regras de qualidade (sem ID, turbina ou data = descartado) |
| **Gold** | `FactTurbineEvents` | Dados enriquecidos: atributos de tempo (minuto, hora, dia...) e faixas de **vento** e **temperatura** |

A movimentação entre camadas é **automática**, feita por **update policies encadeadas**:

```
RawTurbineEvents ──(update policy)──▶ CleanTurbineEvents ──(update policy)──▶ FactTurbineEvents
```

Cada nova ingestão na Bronze dispara a função de limpeza (`fx_cleanTurbineEvents`). Cada gravação na Silver dispara a função de enriquecimento (`fx_factTurbineEvents`). Não há agendador: o processamento acontece no momento da ingestão.

### Regras de negócio da camada Gold

| Faixa de vento (`WindBand`) | Velocidade (m/s) |
|---|---|
| Low | < 4 |
| Normal | 4 a 10 |
| Strong | 10 a 18 |
| Storm | ≥ 18 |

| Faixa de temperatura (`TemperatureBand`) | Nacele (°C) |
|---|---|
| Normal | < 40 |
| Warm | 40 a 55 |
| Hot | ≥ 55 |

Leituras nulas de sensor são classificadas como **Unknown**, para que uma falha de sensor não apareça como tempestade ou superaquecimento.

---

## 📊 Consumo dos dados

**Real-Time Dashboard**, com atualização ao vivo e filtro de período:
- Energia gerada por turbina, minuto a minuto
- Últimas 20 leituras: status, vento, temperatura da nacele e potência

**Activator**: alertas disparados a partir dos tiles do dashboard (por exemplo, temperatura elevada ou vento forte).

**Power BI**: Semantic Model em DirectQuery sobre o KQL Database, para relatórios analíticos.

O relatório analítico utiliza a tabela Gold `FactTurbineEvents` e inclui indicadores de energia gerada, potência instantânea média, temperatura média da nacele e velocidade média do vento. Também foram adicionados indicadores operacionais para turbinas com falha e em manutenção preventiva, além de filtros por turbina, região, status e período do evento.

As medidas de status contam turbinas distintas no contexto de filtro selecionado:

```dax
Turbines in Fault =
CALCULATE(
    DISTINCTCOUNT('Kusto Query Result'[TurbineId]),
    'Kusto Query Result'[Status] = "Fault"
)

Turbines in Maintenance =
CALCULATE(
    DISTINCTCOUNT('Kusto Query Result'[TurbineId]),
    'Kusto Query Result'[Status] = "Preventive Maintenance"
)
```

**Nota:** esses indicadores representam turbinas distintas com eventos do status correspondente dentro do período filtrado; não devem ser interpretados isoladamente como uma fotografia garantida do estado operacional atual.

---

## 📁 Estrutura do repositório

```
├── docs/
│   └── arquitetura.png            # Diagrama da solução
├── fabric/                        # Itens do workspace sincronizados pela integração Git do Fabric
├── kql/
│   ├── 00_setup/                  # Organização das tabelas em pastas
│   ├── 02_silver/                 # Função, tabela e update policy da Silver
│   ├── 03_gold/                   # Função, tabela e update policy da Gold
│   ├── 04_dashboard/              # Queries dos tiles do Real-Time Dashboard
│   └── 99_validacao/              # Queries de qualidade de dados
└── README.md
```

> A pasta `fabric/` é mantida pela integração Git do Fabric: cada item (Eventstream, Eventhouse, Querysets, Dashboard, Activator, Notebook, Semantic Model, Report) fica numa pasta no formato `NomeDoItem.TipoDoItem`.

---

## ▶️ Como reproduzir

1. Crie um workspace no Microsoft Fabric (com capacidade ou trial).
2. Crie um **Eventhouse**. O KQL Database é criado junto.
3. Crie um **Eventstream** com uma origem **Custom Endpoint** e destinos para o **Lakehouse** e para a tabela `RawTurbineEvents` no KQL Database.
4. Execute o **Notebook** para simular o envio de eventos. A connection string do Custom Endpoint é obtida em tempo de execução pela API do Eventstream (`semantic-link-labs`), sem chaves no código.
5. Rode os scripts KQL na ordem: `02_silver` → `03_gold` → `00_setup`.
6. Valide com os scripts de `99_validacao`.
7. Monte o **Real-Time Dashboard** com as queries de `04_dashboard` e configure os alertas no **Activator**.
8. Crie o **Semantic Model** (DirectQuery) e os relatórios no **Power BI**.

---

## 💡 Aprendizados

- Ingestão e processamento de **streaming** no Fabric com Eventstream e Eventhouse
- **KQL**: `project`, `where`, `summarize`, `bin`, `case`, `top`, funções armazenadas
- **Update policies** encadeadas como alternativa a jobs agendados de ETL
- Comandos de gerenciamento: `.create-or-alter function`, `.alter table policy update`, `.execute database script`
- Validações de qualidade de dados (duplicidade, nulos)
- Construção de dashboards em tempo real e alertas com Activator
- Integração do KQL Database com Power BI via DirectQuery

---

## 👤 Autor

**Júlio César Silva de Freitas**: Engenheiro de Dados
[LinkedIn](https://www.linkedin.com/in/juliocsilvafreitas/) · [GitHub](https://github.com/juliofreitas77)
