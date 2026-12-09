%Macro SQLRatio(Var, z_numerator, z_denominator);

        (Case
            When Missing(&z_numerator.) And Missing(&z_denominator. ) Then -9999900
            When Missing(&z_numerator.) And &z_denominator. <= 0 Then -9999901
            When Missing(&z_numerator.) And &z_denominator.  > 0 Then -9999902
            When &z_numerator. <=0 And Missing(&z_denominator. ) Then -9999910
            When &z_numerator. <=0 And &z_denominator. <= 0 Then -9999911
            When &z_numerator. > 0 And Missing(&z_denominator. ) Then -9999920
            When &z_numerator. > 0 And &z_denominator. <= 0 Then -9999921
            Else Int( &z_numerator. / &z_denominator. * 100) / 100
        End) As &Var.

%Mend;
