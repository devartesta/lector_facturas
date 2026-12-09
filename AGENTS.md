# Ventas y cierres

- Las ventas de SL, LTD e INC no se recalculan después de las 23:59 del día 1
  del mes siguiente al cierre, en Europe/Madrid. Ejemplo: noviembre de 2026
  queda cerrado el 1 de diciembre de 2026 a las 23:59.
- Respeta las publicaciones ya validadas y los archivos bloqueados de Drive.
  No los regeneres ni los sustituyas automáticamente. Una revisión de un mes
  cerrado es de solo lectura y muestra discrepancias, sin reabrir el cierre.
- El detalle publicado guardado en `finance.sales_period_freezes` es la fuente
  del PyG cerrado. Si falta, conserva el Excel original publicado; no rehagas
  sus ventas a partir del Shopify actual. No sobrescribas cierres existentes.
- Una corrección de un cierre exige una instrucción expresa y documentada.
- Véase `docs/sales-month-close.md` para el procedimiento y la revisión mensual.

# Compras de oficina y amortizaciones

- Los nombres de proveedores deben figurar siempre en MAYÚSCULAS, tanto al
  darlos de alta en BD como al mostrarlos en el PyG.
- Las facturas deben usar el formato habitual `PROVEEDOR_AAAAMMDD_NUMEROFACTURA.pdf`,
  con el proveedor en MAYÚSCULAS y la fecha real de emisión. Reutilizar
  `invoice_ingestion.build_final_name`; no añadir importe, moneda ni guiones a la fecha.
- Los originales van en `Artesta Store, S.L/AAAA/AAAAMM/expenses/opex/amortization`,
  por fecha de emisión. Una confirmación de pedido no sustituye a la factura.
- Corrección expresa de Adrià del 09/12/2026: ACTIVA 2026/097 y la primera factura TUTROCITO 20261143987 corresponden a noviembre. Las demás facturas disponibles de las compras de oficina (PCCOMPONENTES 12026509376, MEDIAMARKT E601-B001260000114242 y E601-B001260000114243, suplemento TUTROCITO 20261245196) corresponden a diciembre por su fecha de emisión y sus originales se ubican en `2026/202612/expenses/opex/amortization`. Esta instrucción sustituye la agrupación documental de las cinco facturas en noviembre indicada el 03/12/2026. El mes documental no aprueba cuotas ni gastos directos.
- En el PyG de SL se muestran `OPEX > Amortization` y los proveedores identificados.
  Las cuotas y el inicio siguen pendientes de decisión de Adrià (03/12/2026).
- No imputar directamente el neto de las facturas de adquisición al PyG ni calcular
  cuotas provisionales. El colector excluye esos originales del gasto; la estructura
  queda a cero hasta que se apruebe el plan. Mantener sin alta los proveedores desconocidos.
- Las facturas completas de MediaMarkt de 03/12/2026 sustituyen a las simplificadas;
  estas se conservan en `superseded` y nunca se suman como nuevas compras.

## Office — instrucción expresa de Adrià del 09/12/2026

- Nueva categoría `OPEX > Office` para alquiler y gastos de oficina. Proveedores en MAYÚSCULAS.
- Excepción aprobada: TUTROCITO 20261143987 (emisión 27/11/2026; neto 173,62 EUR; IVA 36,45 EUR; total 210,07 EUR) se imputa en noviembre de 2026 a Office (corrección expresa posterior del 09/12/2026). Se conserva el original en la carpeta documental de amortization de noviembre y se reutiliza su Drive ID, sin duplicarlo.
- El suplemento TUTROCITO 20261245196 de 60,45 EUR sigue pendiente, sin gasto. Las demás adquisiciones mantienen su tratamiento pendiente de amortización.
- ACTIVA es la agencia (GRUPO EMPRESARIAL E5E, S.L.); reclasificar su comisión a Office sin cambiar importes ni período. JOSEL, S.L.U. (B08236127) es el arrendador; su factura FD/561/26 corresponde a febrero de 2027. No cargar depósitos ni ese alquiler a diciembre.
