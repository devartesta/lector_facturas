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

# Compras de oficina — Office (instrucción vigente de Adrià, 09/12/2026)

- Proveedores siempre en MAYÚSCULAS en BD y PyG. Facturas con formato `PROVEEDOR_AAAAMMDD_NUMEROFACTURA.pdf`, usando fecha real de emisión e `invoice_ingestion.build_final_name`.
- Adrià reclasifica las compras de oficina que estaban en Amortization a `OPEX > Office`, como gasto directo. Esta instrucción sustituye el tratamiento pendiente de amortización de esas compras y la anterior exclusión del suplemento de TUTROCITO. Los proveedores AMAZON, BOUTIQUETABLERO, CREATE, IKEA, MEDIAMARKT, PCCOMPONENTES, SKLUM, SWEEEK, THEMASIE y TUTROCITO van a `expenses/opex/office`.
- Noviembre de 2026: ACTIVA 2026/097 (neto 1.570,91 EUR) y primera TUTROCITO 20261143987 (neto 173,62 EUR; IVA 36,45 EUR; total 210,07 EUR).
- Diciembre de 2026: PCCOMPONENTES 12026509376, MEDIAMARKT E601-B001260000114242 y E601-B001260000114243, y suplemento TUTROCITO 20261245196, según sus fechas de emisión. No volver a agrupar estos originales en noviembre.
- Originales de estas compras en `Artesta Store, S.L/AAAA/AAAAMM/expenses/opex/office`, con el mismo Drive ID. Una confirmación de pedido no sustituye a la factura. Los demás proveedores quedan a cero hasta disponer de su factura.
- Las facturas completas de MEDIAMARKT de 03/12/2026 sustituyen a las simplificadas; las simplificadas se conservan en `superseded` y nunca se suman como nuevas compras.
- ACTIVA es la agencia (GRUPO EMPRESARIAL E5E, S.L.); JOSEL, S.L.U. (B08236127) es el arrendador. Su factura FD/561/26 corresponde a febrero de 2027: no cargar ese alquiler ni depósitos a diciembre de 2026.
